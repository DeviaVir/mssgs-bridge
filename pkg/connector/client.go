package connector

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/util/ptr"
	"go.mau.fi/util/variationselector"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"

	"github.com/DeviaVir/mssgs-bridge/pkg/mcpclient"
)

type MssgsClient struct {
	Main      *MssgsConnector
	UserLogin *bridgev2.UserLogin
	Meta      *UserLoginMetadata

	mcp       *mcpclient.Client
	assetHTTP *http.Client

	mu                 sync.RWMutex
	loggedIn           atomic.Bool
	account            *mcpclient.Account
	channels           map[string]mcpclient.Channel
	servers            map[string]mcpclient.ManageableServer
	dmPartnerByCh      map[string]string
	dmChannelByPartner map[string]string
	friendsByName      map[string]string
	friendsByGUID      map[string]mcpclient.Friend
	mutedChannels      map[string]time.Time
	mutedServers       map[string]time.Time
	blockedUsers       map[string]bool
	dmRequests         map[string]mcpclient.DMRequest
	lastSeenCMS        map[string]int64
	lastConfirmedRead  map[string]int64
	subscribed         map[string]bool
	recentlySent       map[string]time.Time
	lastMarkRead       map[string]time.Time
	profileCache       map[string]*mcpclient.Profile
	viewingChannel     string
	cancelLoop         context.CancelFunc
	loopWG             sync.WaitGroup
}

var (
	_ bridgev2.NetworkAPI                        = (*MssgsClient)(nil)
	_ bridgev2.NetworkAPIWithUserID              = (*MssgsClient)(nil)
	_ bridgev2.BackfillingNetworkAPI             = (*MssgsClient)(nil)
	_ bridgev2.BackfillingNetworkAPIWithLimits   = (*MssgsClient)(nil)
	_ bridgev2.EditHandlingNetworkAPI            = (*MssgsClient)(nil)
	_ bridgev2.RedactionHandlingNetworkAPI       = (*MssgsClient)(nil)
	_ bridgev2.ReactionHandlingNetworkAPI        = (*MssgsClient)(nil)
	_ bridgev2.ReadReceiptHandlingNetworkAPI     = (*MssgsClient)(nil)
	_ bridgev2.TypingHandlingNetworkAPI          = (*MssgsClient)(nil)
	_ bridgev2.ChatViewingNetworkAPI             = (*MssgsClient)(nil)
	_ bridgev2.MuteHandlingNetworkAPI            = (*MssgsClient)(nil)
	_ bridgev2.UserBlockingNetworkAPI            = (*MssgsClient)(nil)
	_ bridgev2.MessageRequestAcceptingNetworkAPI = (*MssgsClient)(nil)
	_ bridgev2.DeleteChatHandlingNetworkAPI      = (*MssgsClient)(nil)
	_ bridgev2.IdentifierResolvingNetworkAPI     = (*MssgsClient)(nil)
	_ bridgev2.GhostDMCreatingNetworkAPI         = (*MssgsClient)(nil)
	_ bridgev2.ContactListingNetworkAPI          = (*MssgsClient)(nil)
	_ bridgev2.UserSearchingNetworkAPI           = (*MssgsClient)(nil)
	_ bridgev2.RoomNameHandlingNetworkAPI        = (*MssgsClient)(nil)
	_ bridgev2.MediaResolvingNetworkAPI          = (*MssgsClient)(nil)
	_ bridgev2.ViewLimitedMediaHandlingNetworkAPI = (*MssgsClient)(nil)
)

func NewMssgsClient(main *MssgsConnector, login *bridgev2.UserLogin, meta *UserLoginMetadata) *MssgsClient {
	return &MssgsClient{
		Main:      main,
		UserLogin: login,
		Meta:      meta,
		assetHTTP: &http.Client{Timeout: 30 * time.Second},

		channels:           make(map[string]mcpclient.Channel),
		servers:            make(map[string]mcpclient.ManageableServer),
		dmPartnerByCh:      make(map[string]string),
		dmChannelByPartner: make(map[string]string),
		friendsByName:      make(map[string]string),
		friendsByGUID:      make(map[string]mcpclient.Friend),
		mutedChannels:      make(map[string]time.Time),
		mutedServers:       make(map[string]time.Time),
		blockedUsers:       make(map[string]bool),
		dmRequests:         make(map[string]mcpclient.DMRequest),
		lastSeenCMS:        make(map[string]int64),
		lastConfirmedRead:  make(map[string]int64),
		subscribed:         make(map[string]bool),
		recentlySent:       make(map[string]time.Time),
		lastMarkRead:       make(map[string]time.Time),
		profileCache:       make(map[string]*mcpclient.Profile),
	}
}

func (c *MssgsClient) GetUserID() networkid.UserID {
	if c.Meta != nil && c.Meta.UserGUID != "" {
		return networkid.UserID(c.Meta.UserGUID)
	}
	return networkid.UserID(c.UserLogin.ID)
}

func (c *MssgsClient) IsThisUser(_ context.Context, userID networkid.UserID) bool {
	return string(userID) == string(c.GetUserID())
}

func (c *MssgsClient) IsLoggedIn() bool {
	return c.loggedIn.Load()
}

func (c *MssgsClient) makePortalKey(portalID string) networkid.PortalKey {
	return networkid.PortalKey{
		ID:       networkid.PortalID(portalID),
		Receiver: c.UserLogin.ID,
	}
}

func (c *MssgsClient) makeEventSender(authorGUID string) bridgev2.EventSender {
	if authorGUID == "" || authorGUID == string(c.GetUserID()) {
		return bridgev2.EventSender{
			IsFromMe:    true,
			SenderLogin: c.UserLogin.ID,
			Sender:      c.GetUserID(),
		}
	}
	return bridgev2.EventSender{
		Sender: networkid.UserID(authorGUID),
	}
}

func (c *MssgsClient) Connect(ctx context.Context) {
	c.Disconnect()

	token, err := c.Meta.ResolveToken()
	if err != nil || token == "" {
		c.loggedIn.Store(false)
		c.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      "mssgs-token-missing",
			Message:    fmt.Sprintf("Failed to load mssgs MCP token: %v", err),
		})
		return
	}

	mcpURL := c.Meta.MCPURL
	if mcpURL == "" {
		mcpURL = c.Main.Config.DefaultMCPURL
	}
	c.mcp = mcpclient.New(mcpURL, token)

	loopCtx, cancel := context.WithCancel(c.Main.br.BackgroundCtx)
	c.mu.Lock()
	c.cancelLoop = cancel
	c.mu.Unlock()

	c.loopWG.Add(1)
	go c.runSupervisor(loopCtx)
}

func (c *MssgsClient) Disconnect() {
	c.mu.Lock()
	cancel := c.cancelLoop
	c.cancelLoop = nil
	viewing := c.viewingChannel
	c.viewingChannel = ""
	c.mu.Unlock()

	if viewing != "" && c.mcp != nil {
		leaveCtx, leaveCancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = c.mcp.LeaveDMChat(leaveCtx, viewing)
		leaveCancel()
	}
	if cancel != nil {
		cancel()
	}
	c.loopWG.Wait()
	c.loggedIn.Store(false)
}

func (c *MssgsClient) LogoutRemote(ctx context.Context) {
	c.Disconnect()
}

func (c *MssgsClient) runSupervisor(ctx context.Context) {
	defer c.loopWG.Done()
	log := c.UserLogin.Log

	backoff := 2 * time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		_ = c.mcp.Initialize(ctx)
		acc, err := c.mcp.GetAccount(ctx)
		if err != nil {
			c.loggedIn.Store(false)
			log.Warn().Err(err).Dur("retry_in", backoff).Msg("Unable to reach local mssgs MCP server; retrying")
			c.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateTransientDisconnect,
				Error:      "mssgs-mcp-unreachable",
				Message:    fmt.Sprintf("Local mssgs desktop app MCP server unreachable: %v", err),
			})
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff < 30*time.Second {
				backoff *= 2
			}
			continue
		}

		backoff = 2 * time.Second
		c.mu.Lock()
		c.account = acc
		if acc.UserGUID != "" {
			c.Meta.UserGUID = acc.UserGUID
		}
		if acc.Username != "" {
			c.Meta.Username = acc.Username
		}
		// Reset subscription map on reconnect since desktop app restart clears subscriptions.
		c.subscribed = make(map[string]bool)
		c.mu.Unlock()
		c.loggedIn.Store(true)

		remoteName := acc.DisplayName
		if remoteName == "" {
			remoteName = acc.Username
		}
		c.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateConnected,
			RemoteName: remoteName,
			RemoteProfile: status.RemoteProfile{
				Username: acc.Username,
				Name:     remoteName,
			},
		})
		log.Info().Str("username", acc.Username).Str("user_guid", acc.UserGUID).Msg("Connected to local mssgs MCP server")

		c.syncAll(ctx, true)

		sessionCtx, sessionCancel := context.WithCancel(ctx)
		var sessionWG sync.WaitGroup
		sessionWG.Add(1)
		go func() {
			defer sessionWG.Done()
			c.runPoller(sessionCtx)
		}()

		err = c.mcp.StreamSSE(sessionCtx, func(method string, params json.RawMessage) {
			c.handleSSENotification(sessionCtx, method, params)
		})
		sessionCancel()
		sessionWG.Wait()

		if ctx.Err() != nil {
			return
		}
		log.Warn().Err(err).Msg("mssgs MCP SSE stream ended; reconnecting")
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
	}
}

func (c *MssgsClient) runPoller(ctx context.Context) {
	interval := time.Duration(c.Main.Config.PollIntervalSeconds) * time.Second
	if interval < 5*time.Second {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.syncAll(ctx, false)
		}
	}
}

func parseMuteUntil(entry mcpclient.MutedEntry) time.Time {
	untilMs := entry.EffectiveUntilMs()
	if entry.Indefinite || untilMs <= 0 {
		return event.MutedForever
	}
	return time.UnixMilli(untilMs)
}

func (c *MssgsClient) syncAccountAuxState(ctx context.Context) {
	if friends, err := c.mcp.ListFriends(ctx); err == nil {
		c.mu.Lock()
		for _, f := range friends {
			if f.UserGUID != "" {
				c.friendsByGUID[f.UserGUID] = f
				if f.Username != "" {
					c.friendsByName[strings.ToLower(f.Username)] = f.UserGUID
				}
			}
		}
		c.mu.Unlock()
	}

	if servers, err := c.mcp.ListManageableServers(ctx); err == nil {
		c.mu.Lock()
		for _, s := range servers {
			if s.ServerGUID != "" {
				c.servers[s.ServerGUID] = s
			}
		}
		c.mu.Unlock()
	}

	if mutes, err := c.mcp.ListMutes(ctx); err == nil && mutes != nil {
		newCh := make(map[string]time.Time, len(mutes.MutedChannels))
		for _, m := range mutes.MutedChannels {
			if m.ChannelGUID != "" {
				newCh[m.ChannelGUID] = parseMuteUntil(m)
			}
		}
		newSrv := make(map[string]time.Time, len(mutes.MutedServers))
		for _, m := range mutes.MutedServers {
			if m.ServerGUID != "" {
				newSrv[m.ServerGUID] = parseMuteUntil(m)
			}
		}
		c.mu.Lock()
		c.mutedChannels = newCh
		c.mutedServers = newSrv
		c.mu.Unlock()
	}

	if blocked, err := c.mcp.ListBlocked(ctx); err == nil {
		newBlocked := make(map[string]bool, len(blocked))
		for _, u := range blocked {
			if u.UserGUID != "" {
				newBlocked[u.UserGUID] = true
			}
		}
		c.mu.Lock()
		c.blockedUsers = newBlocked
		c.mu.Unlock()
	}
}

func (c *MssgsClient) syncAll(ctx context.Context, isInitial bool) {
	log := c.UserLogin.Log
	c.syncAccountAuxState(ctx)

	channels, err := c.mcp.ListChannels(ctx)
	if err != nil {
		log.Warn().Err(err).Msg("Failed to list exposed mssgs channels")
		return
	}

	// Prioritize DMs first for live SSE subscription slots, then community text channels.
	ordered := make([]mcpclient.Channel, 0, len(channels))
	for _, ch := range channels {
		if ch.Type == "dm" {
			ordered = append(ordered, ch)
		}
	}
	for _, ch := range channels {
		if ch.Type != "dm" && ch.Type != "voice" && ch.Type != "watch_party" {
			ordered = append(ordered, ch)
		}
	}

	seenServers := make(map[string]string) // server_guid -> server_name

	for _, ch := range ordered {
		c.mu.Lock()
		_, existed := c.channels[ch.ChannelGUID]
		c.channels[ch.ChannelGUID] = ch
		isSub := c.subscribed[ch.ChannelGUID]
		prevCMS := c.lastSeenCMS[ch.ChannelGUID]
		prevRead := c.lastConfirmedRead[ch.ChannelGUID]
		c.mu.Unlock()

		if !isSub {
			if err := c.mcp.SubscribeChannel(ctx, ch.ChannelGUID); err == nil {
				c.mu.Lock()
				c.subscribed[ch.ChannelGUID] = true
				c.mu.Unlock()
				log.Debug().Str("channel_guid", ch.ChannelGUID).Str("name", ch.Name).Msg("Subscribed to mssgs channel")
			} else {
				log.Debug().Err(err).Str("channel_guid", ch.ChannelGUID).Msg("Could not subscribe to mssgs channel (will rely on stamp polling)")
			}
		}

		stamp, stampErr := c.mcp.GetChannelStamp(ctx, ch.ChannelGUID)
		latestCMS := int64(0)
		confirmedCMS := int64(0)
		if stampErr == nil && stamp != nil {
			latestCMS = stamp.Timestamp
			confirmedCMS = stamp.ConfirmedTimestamp
			if stamp.ServerGUID != "" && ch.ServerGUID == "" {
				ch.ServerGUID = stamp.ServerGUID
				c.mu.Lock()
				c.channels[ch.ChannelGUID] = ch
				c.mu.Unlock()
			}
		}

		// Create parent Space portal for community server channels when enabled.
		if c.Main.Config.WantServerSpaces() && ch.Type != "dm" && ch.ServerGUID != "" {
			if _, ok := seenServers[ch.ServerGUID]; !ok {
				seenServers[ch.ServerGUID] = ch.ServerName
				if isInitial || !existed {
					c.syncServerSpace(ctx, ch.ServerGUID, ch.ServerName)
				}
			}
		}

		if isInitial || !existed {
			if ch.Type == "dm" {
				c.resolveDMPartner(ctx, ch)
			}
			chatInfo := c.buildChatInfo(ctx, ch)
			var latestTS time.Time
			if latestCMS > 0 {
				latestTS = time.UnixMilli(latestCMS)
			}
			c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.ChatResync{
				EventMeta: simplevent.EventMeta{
					Type:         bridgev2.RemoteEventChatResync,
					PortalKey:    c.makePortalKey(ch.ChannelGUID),
					CreatePortal: true,
					Timestamp:    latestTS,
				},
				ChatInfo:        chatInfo,
				LatestMessageTS: latestTS,
			})
			c.mu.Lock()
			if latestCMS > c.lastSeenCMS[ch.ChannelGUID] {
				c.lastSeenCMS[ch.ChannelGUID] = latestCMS
			}
			if confirmedCMS > c.lastConfirmedRead[ch.ChannelGUID] {
				c.lastConfirmedRead[ch.ChannelGUID] = confirmedCMS
			}
			c.mu.Unlock()
			continue
		}

		if latestCMS > prevCMS {
			c.catchUpChannel(ctx, ch.ChannelGUID, prevCMS)
		}

		// Sync read receipts from mssgs -> Beeper when user read the chat on another mssgs device.
		if confirmedCMS > prevRead && confirmedCMS > 0 {
			c.mu.Lock()
			c.lastConfirmedRead[ch.ChannelGUID] = confirmedCMS
			c.mu.Unlock()
			c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.Receipt{
				EventMeta: simplevent.EventMeta{
					Type:         bridgev2.RemoteEventReadReceipt,
					PortalKey:    c.makePortalKey(ch.ChannelGUID),
					Sender:       c.makeEventSender(string(c.GetUserID())),
					OnlyExisting: true,
					Timestamp:    time.UnixMilli(confirmedCMS),
				},
				ReadUpTo:            time.UnixMilli(confirmedCMS),
				ReadUpToStreamOrder: confirmedCMS,
			})
		}
	}

	if c.Main.Config.WantDMRequests() {
		c.syncDMRequests(ctx)
	}
}

func (c *MssgsClient) syncServerSpace(ctx context.Context, serverGUID, serverName string) {
	c.mu.RLock()
	srv, hasSrv := c.servers[serverGUID]
	c.mu.RUnlock()
	if serverName == "" && hasSrv {
		serverName = srv.Name
	}
	if serverName == "" {
		serverName = "mssgs Server"
	}
	members := bridgev2.ChatMemberMap{}
	members.Set(bridgev2.ChatMember{
		EventSender: c.makeEventSender(string(c.GetUserID())),
		Membership:  event.MembershipJoin,
	})
	info := &bridgev2.ChatInfo{
		Name: ptr.Ptr(serverName),
		Type: ptr.Ptr(database.RoomTypeSpace),
		Members: &bridgev2.ChatMemberList{
			IsFull:    false,
			MemberMap: members,
		},
		ExtraUpdates: func(_ context.Context, p *bridgev2.Portal) bool {
			meta, _ := p.Metadata.(*PortalMetadata)
			if meta == nil {
				meta = &PortalMetadata{}
				p.Metadata = meta
			}
			meta.ChannelType = "space"
			meta.ServerGUID = serverGUID
			meta.ServerName = serverName
			return true
		},
	}
	if hasSrv && srv.Icon != "" {
		iconURL := srv.Icon
		info.Avatar = &bridgev2.Avatar{
			ID: networkid.AvatarID(iconURL),
			Get: func(ctx context.Context) ([]byte, error) {
				data, _, _, err := c.downloadAsset(ctx, iconURL)
				return data, err
			},
		}
	}
	c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventChatResync,
			PortalKey:    c.makePortalKey(PortalPrefixServer + serverGUID),
			CreatePortal: true,
		},
		ChatInfo: info,
	})
}

func (c *MssgsClient) syncDMRequests(ctx context.Context) {
	reqs, err := c.mcp.ViewDMRequests(ctx)
	if err != nil {
		return
	}
	active := make(map[string]mcpclient.DMRequest, len(reqs))
	for _, r := range reqs {
		id := r.EffectiveID()
		if id == "" {
			continue
		}
		active[id] = r
		c.mu.RLock()
		_, existed := c.dmRequests[id]
		c.mu.RUnlock()
		if !existed {
			portalID := PortalPrefixDMRequest + id
			senderGUID := r.EffectiveUserGUID()
			members := bridgev2.ChatMemberMap{}
			members.Set(bridgev2.ChatMember{
				EventSender: c.makeEventSender(string(c.GetUserID())),
				Membership:  event.MembershipJoin,
			})
			var otherID networkid.UserID
			if senderGUID != "" {
				otherID = networkid.UserID(senderGUID)
				var uinfo *bridgev2.UserInfo
				if p, err := c.fetchProfileCached(ctx, senderGUID); err == nil && p != nil {
					uinfo = c.profileToUserInfo(p)
				} else {
					uinfo = &bridgev2.UserInfo{Name: ptr.Ptr(r.EffectiveName())}
				}
				members.Set(bridgev2.ChatMember{
					EventSender: bridgev2.EventSender{Sender: otherID},
					Membership:  event.MembershipJoin,
					UserInfo:    uinfo,
				})
			}
			ts := time.Now()
			if r.CreatedAt > 0 {
				ts = time.UnixMilli(r.CreatedAt)
			}
			c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.ChatResync{
				EventMeta: simplevent.EventMeta{
					Type:         bridgev2.RemoteEventChatResync,
					PortalKey:    c.makePortalKey(portalID),
					CreatePortal: true,
					Timestamp:    ts,
				},
				ChatInfo: &bridgev2.ChatInfo{
					Type:           ptr.Ptr(database.RoomTypeDM),
					MessageRequest: ptr.Ptr(true),
					Members: &bridgev2.ChatMemberList{
						IsFull:      true,
						OtherUserID: otherID,
						MemberMap:   members,
					},
					ExtraUpdates: func(_ context.Context, p *bridgev2.Portal) bool {
						meta, _ := p.Metadata.(*PortalMetadata)
						if meta == nil {
							meta = &PortalMetadata{}
							p.Metadata = meta
						}
						meta.ChannelType = "dm_request"
						meta.DMRequestID = id
						meta.OtherUserGUID = senderGUID
						meta.ChannelName = r.EffectiveName()
						return true
					},
				},
			})
			intro := r.Message
			if intro == "" {
				intro = fmt.Sprintf("%s sent you a DM request on mssgs. Accept this request to start chatting.", r.EffectiveName())
			}
			c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.PreConvertedMessage{
				EventMeta: simplevent.EventMeta{
					Type:         bridgev2.RemoteEventMessage,
					PortalKey:    c.makePortalKey(portalID),
					Sender:       c.makeEventSender(senderGUID),
					CreatePortal: true,
					Timestamp:    ts,
				},
				ID: networkid.MessageID("dmreq-intro-" + id),
				Data: &bridgev2.ConvertedMessage{
					Parts: []*bridgev2.ConvertedMessagePart{{
						Type: event.EventMessage,
						Content: &event.MessageEventContent{
							MsgType: event.MsgNotice,
							Body:    intro,
						},
					}},
				},
			})
		}
	}

	c.mu.Lock()
	for prevID := range c.dmRequests {
		if _, stillOpen := active[prevID]; !stillOpen {
			delete(c.dmRequests, prevID)
			c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.ChatDelete{
				EventMeta: simplevent.EventMeta{
					Type:         bridgev2.RemoteEventChatDelete,
					PortalKey:    c.makePortalKey(PortalPrefixDMRequest + prevID),
					OnlyExisting: true,
				},
				OnlyForMe: true,
			})
		}
	}
	for id, req := range active {
		c.dmRequests[id] = req
	}
	c.mu.Unlock()
}

func (c *MssgsClient) catchUpChannel(ctx context.Context, channelGUID string, afterCMS int64) {
	resp, err := c.mcp.ReadChannel(ctx, channelGUID, 50)
	if err != nil {
		c.UserLogin.Log.Warn().Err(err).Str("channel_guid", channelGUID).Msg("Failed to catch up mssgs channel")
		return
	}
	for _, msg := range resp.Messages {
		if msg.CMS <= afterCMS {
			continue
		}
		c.enqueueIncomingMessage(msg)
	}
}

func (c *MssgsClient) resolveDMPartner(ctx context.Context, ch mcpclient.Channel) string {
	c.mu.RLock()
	if partner := c.dmPartnerByCh[ch.ChannelGUID]; partner != "" {
		c.mu.RUnlock()
		return partner
	}
	if uid := c.friendsByName[strings.ToLower(ch.Name)]; uid != "" {
		c.mu.RUnlock()
		c.mu.Lock()
		c.dmPartnerByCh[ch.ChannelGUID] = uid
		c.dmChannelByPartner[uid] = ch.ChannelGUID
		c.mu.Unlock()
		return uid
	}
	c.mu.RUnlock()

	selfGUID := string(c.GetUserID())

	if users, err := c.mcp.GetPresence(ctx, ch.ChannelGUID); err == nil {
		for _, u := range users {
			if u.UserGUID != "" && u.UserGUID != selfGUID {
				c.mu.Lock()
				c.dmPartnerByCh[ch.ChannelGUID] = u.UserGUID
				c.dmChannelByPartner[u.UserGUID] = ch.ChannelGUID
				c.mu.Unlock()
				return u.UserGUID
			}
		}
	}

	if rc, err := c.mcp.ReadChannel(ctx, ch.ChannelGUID, 50); err == nil {
		for _, msg := range rc.Messages {
			if msg.AuthorGUID != "" && msg.AuthorGUID != selfGUID {
				c.mu.Lock()
				c.dmPartnerByCh[ch.ChannelGUID] = msg.AuthorGUID
				c.dmChannelByPartner[msg.AuthorGUID] = ch.ChannelGUID
				c.mu.Unlock()
				return msg.AuthorGUID
			}
		}
	}

	return ""
}

func (c *MssgsClient) computeMuteState(ch mcpclient.Channel) *time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if until, ok := c.mutedChannels[ch.ChannelGUID]; ok {
		return ptr.Ptr(until)
	}
	if ch.ServerGUID != "" {
		if until, ok := c.mutedServers[ch.ServerGUID]; ok {
			return ptr.Ptr(until)
		}
	}
	return ptr.Ptr(bridgev2.Unmuted)
}

func (c *MssgsClient) buildChatInfo(ctx context.Context, ch mcpclient.Channel) *bridgev2.ChatInfo {
	members := bridgev2.ChatMemberMap{}
	members.Set(bridgev2.ChatMember{
		EventSender: bridgev2.EventSender{
			IsFromMe:    true,
			SenderLogin: c.UserLogin.ID,
			Sender:      c.GetUserID(),
		},
		Membership: event.MembershipJoin,
	})

	userLocal := &bridgev2.UserLocalPortalInfo{
		MutedUntil: c.computeMuteState(ch),
	}

	if ch.Type == "dm" {
		partnerGUID := c.resolveDMPartner(ctx, ch)
		var otherID networkid.UserID
		var isBlocked *bool
		if partnerGUID != "" {
			otherID = networkid.UserID(partnerGUID)
			c.mu.RLock()
			blocked := c.blockedUsers[partnerGUID]
			c.mu.RUnlock()
			isBlocked = ptr.Ptr(blocked)

			var uinfo *bridgev2.UserInfo
			if p, err := c.fetchProfileCached(ctx, partnerGUID); err == nil && p != nil {
				uinfo = c.profileToUserInfo(p)
			} else if ch.Name != "" {
				uinfo = &bridgev2.UserInfo{Name: ptr.Ptr(ch.Name)}
			}
			members.Set(bridgev2.ChatMember{
				EventSender: bridgev2.EventSender{Sender: otherID},
				Membership:  event.MembershipJoin,
				UserInfo:    uinfo,
			})
		}
		return &bridgev2.ChatInfo{
			Type: ptr.Ptr(database.RoomTypeDM),
			Members: &bridgev2.ChatMemberList{
				IsFull:      true,
				OtherUserID: otherID,
				MemberMap:   members,
			},
			UserLocal:   userLocal,
			UserBlocked: isBlocked,
			CanBackfill: true,
			ExtraUpdates: func(_ context.Context, p *bridgev2.Portal) bool {
				meta, _ := p.Metadata.(*PortalMetadata)
				if meta == nil {
					meta = &PortalMetadata{}
					p.Metadata = meta
				}
				meta.ChannelType = ch.Type
				meta.ServerName = ch.ServerName
				meta.ServerGUID = ch.ServerGUID
				meta.ChannelName = ch.Name
				if partnerGUID != "" {
					meta.OtherUserGUID = partnerGUID
				}
				return true
			},
		}
	}

	// Populate initial community room members from live presence (capped at 50 so huge communities
	// don't stall initial room creation; other members join seamlessly when they post).
	if c.mcp != nil {
		if present, err := c.mcp.GetPresence(ctx, ch.ChannelGUID); err == nil {
			selfGUID := string(c.GetUserID())
			added := 0
			for _, u := range present {
				if u.UserGUID == "" || u.UserGUID == selfGUID {
					continue
				}
				if added >= 50 {
					break
				}
				added++
				uid := networkid.UserID(u.UserGUID)
				display := firstNonEmpty(u.DisplayName, u.Name, u.Username, u.UserGUID)
				uinfo := &bridgev2.UserInfo{
					Name:  ptr.Ptr(display),
					IsBot: ptr.Ptr(u.IsBot),
				}
				if u.Username != "" {
					uinfo.Identifiers = []string{"mssgs:" + u.Username}
				}
				members.Set(bridgev2.ChatMember{
					EventSender: bridgev2.EventSender{Sender: uid},
					Membership:  event.MembershipJoin,
					UserInfo:    uinfo,
				})
			}
		}
	}

	name := ch.Name
	if name != "" && !strings.HasPrefix(name, "#") {
		name = "#" + name
	}
	if ch.ServerName != "" && ch.ServerName != "Direct Messages" && (c.Main.Config.WantServerInChannelName() || !c.Main.Config.WantServerSpaces()) {
		name = fmt.Sprintf("%s (%s)", name, ch.ServerName)
	}

	var parentID *networkid.PortalID
	if c.Main.Config.WantServerSpaces() && ch.ServerGUID != "" {
		pid := networkid.PortalID(PortalPrefixServer + ch.ServerGUID)
		parentID = &pid
	}

	var roomAvatar *bridgev2.Avatar
	if ch.ServerGUID != "" {
		c.mu.RLock()
		srv, hasSrv := c.servers[ch.ServerGUID]
		c.mu.RUnlock()
		if hasSrv && srv.Icon != "" {
			iconURL := srv.Icon
			roomAvatar = &bridgev2.Avatar{
				ID: networkid.AvatarID(iconURL),
				Get: func(ctx context.Context) ([]byte, error) {
					data, _, _, err := c.downloadAsset(ctx, iconURL)
					return data, err
				},
			}
		}
	}

	return &bridgev2.ChatInfo{
		Name:   ptr.Ptr(name),
		Avatar: roomAvatar,
		Type:   ptr.Ptr(database.RoomTypeDefault),
		Members: &bridgev2.ChatMemberList{
			IsFull:                     false,
			ExcludeChangesFromTimeline: true,
			MemberMap:                  members,
		},
		ParentID:    parentID,
		UserLocal:   userLocal,
		CanBackfill: true,
		ExtraUpdates: func(_ context.Context, p *bridgev2.Portal) bool {
			meta, _ := p.Metadata.(*PortalMetadata)
			if meta == nil {
				meta = &PortalMetadata{}
				p.Metadata = meta
			}
			meta.ChannelType = ch.Type
			meta.ServerName = ch.ServerName
			meta.ServerGUID = ch.ServerGUID
			meta.ChannelName = ch.Name
			return true
		},
	}
}

func (c *MssgsClient) handleSSENotification(ctx context.Context, method string, params json.RawMessage) {
	log := c.UserLogin.Log
	switch method {
	case "notifications/mssgs/message":
		var envelope struct {
			Action      string             `json:"action"`
			Event       string             `json:"event"`
			Type        string             `json:"type"`
			ChannelGUID string             `json:"channel_guid"`
			Message     *mcpclient.Message `json:"message"`
		}
		_ = json.Unmarshal(params, &envelope)

		var msg mcpclient.Message
		if envelope.Message != nil && envelope.Message.EffectiveID() != "" {
			msg = *envelope.Message
			if msg.ChannelGUID == "" {
				msg.ChannelGUID = envelope.ChannelGUID
			}
		} else {
			if err := json.Unmarshal(params, &msg); err != nil {
				log.Warn().Err(err).RawJSON("params", params).Msg("Failed to parse SSE message notification")
				return
			}
		}
		if msg.EffectiveID() == "" || msg.ChannelGUID == "" {
			log.Debug().RawJSON("params", params).Msg("Ignoring SSE message notification without id or channel_guid")
			return
		}

		kind := strings.ToLower(firstNonEmpty(envelope.Action, envelope.Event, envelope.Type))
		switch {
		case msg.Deleted || kind == "delete" || kind == "deleted" || kind == "message_deleted":
			c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.MessageRemove{
				EventMeta: simplevent.EventMeta{
					Type:         bridgev2.RemoteEventMessageRemove,
					PortalKey:    c.makePortalKey(msg.ChannelGUID),
					Sender:       c.makeEventSender(msg.AuthorGUID),
					OnlyExisting: true,
					Timestamp:    time.Now(),
				},
				TargetMessage: networkid.MessageID(msg.EffectiveID()),
			})
		case msg.Edited || kind == "edit" || kind == "edited" || kind == "message_edited" || kind == "update":
			c.enqueueIncomingEdit(msg)
		default:
			c.enqueueIncomingMessage(msg)
		}

	case "notifications/mssgs/typing":
		var typ struct {
			ChannelGUID string `json:"channel_guid"`
			UserGUID    string `json:"user_guid"`
			AuthorGUID  string `json:"author_guid"`
			Typing      *bool  `json:"typing"`
		}
		if err := json.Unmarshal(params, &typ); err != nil {
			return
		}
		uid := typ.UserGUID
		if uid == "" {
			uid = typ.AuthorGUID
		}
		if typ.ChannelGUID == "" || uid == "" || uid == string(c.GetUserID()) {
			return
		}
		timeout := 6 * time.Second
		if typ.Typing != nil && !*typ.Typing {
			timeout = 0
		}
		c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.Typing{
			EventMeta: simplevent.EventMeta{
				Type:         bridgev2.RemoteEventTyping,
				PortalKey:    c.makePortalKey(typ.ChannelGUID),
				Sender:       c.makeEventSender(uid),
				OnlyExisting: true,
			},
			Timeout: timeout,
		})

	case "notifications/mssgs/call":
		if !c.Main.Config.WantCallNotifications() {
			return
		}
		var callEvt struct {
			ChannelGUID string `json:"channel_guid"`
			State       string `json:"state"`
			Event       string `json:"event"`
			Type        string `json:"type"`
			CallerGUID  string `json:"caller_guid"`
			UserGUID    string `json:"user_guid"`
			CallerName  string `json:"caller_name"`
			CallID      string `json:"call_id"`
		}
		if err := json.Unmarshal(params, &callEvt); err != nil || callEvt.ChannelGUID == "" {
			return
		}
		state := strings.ToLower(firstNonEmpty(callEvt.State, callEvt.Event, callEvt.Type))
		var body string
		switch state {
		case "incoming", "ringing", "started":
			caller := callEvt.CallerName
			if caller == "" {
				caller = "Someone"
			}
			body = fmt.Sprintf("📞 Incoming voice call from %s — open mssgs to answer", caller)
		case "missed":
			body = "📞 Missed voice call"
		case "ended", "declined":
			body = "📞 Voice call ended"
		default:
			return
		}
		senderGUID := firstNonEmpty(callEvt.CallerGUID, callEvt.UserGUID)
		msgID := fmt.Sprintf("call-%s-%d", firstNonEmpty(callEvt.CallID, state), time.Now().UnixMilli())
		c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.PreConvertedMessage{
			EventMeta: simplevent.EventMeta{
				Type:         bridgev2.RemoteEventMessage,
				PortalKey:    c.makePortalKey(callEvt.ChannelGUID),
				Sender:       c.makeEventSender(senderGUID),
				OnlyExisting: true,
				Timestamp:    time.Now(),
			},
			ID: networkid.MessageID(msgID),
			Data: &bridgev2.ConvertedMessage{
				Parts: []*bridgev2.ConvertedMessagePart{{
					Type: event.EventMessage,
					Content: &event.MessageEventContent{
						MsgType: event.MsgNotice,
						Body:    body,
					},
				}},
			},
		})

	case "notifications/tools/list_changed":
		log.Info().Msg("mssgs MCP tools/list changed; refreshing channels and account state")
		go c.syncAll(ctx, false)
	}
}

func (c *MssgsClient) markRecentlySent(msgID string) {
	if msgID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	c.recentlySent[msgID] = now
	for id, ts := range c.recentlySent {
		if now.Sub(ts) > 2*time.Minute {
			delete(c.recentlySent, id)
		}
	}
}

func (c *MssgsClient) isRecentlySent(msgID string) bool {
	if msgID == "" {
		return false
	}
	c.mu.RLock()
	ts, ok := c.recentlySent[msgID]
	c.mu.RUnlock()
	return ok && time.Since(ts) < 2*time.Minute
}

func (c *MssgsClient) enqueueIncomingMessage(msg mcpclient.Message) {
	msgID := msg.EffectiveID()
	if msgID == "" || msg.ChannelGUID == "" {
		return
	}

	c.mu.Lock()
	if msg.CMS > c.lastSeenCMS[msg.ChannelGUID] {
		c.lastSeenCMS[msg.ChannelGUID] = msg.CMS
	}
	if msg.AuthorGUID != "" && msg.AuthorGUID != string(c.GetUserID()) {
		if ch, ok := c.channels[msg.ChannelGUID]; ok && ch.Type == "dm" {
			c.dmPartnerByCh[msg.ChannelGUID] = msg.AuthorGUID
			c.dmChannelByPartner[msg.AuthorGUID] = msg.ChannelGUID
		}
	}
	c.mu.Unlock()

	if c.isRecentlySent(msgID) {
		return
	}

	ts := time.Now()
	if msg.CMS > 0 {
		ts = time.UnixMilli(msg.CMS)
	}

	c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.Message[mcpclient.Message]{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventMessage,
			PortalKey:    c.makePortalKey(msg.ChannelGUID),
			Sender:       c.makeEventSender(msg.AuthorGUID),
			CreatePortal: true,
			Timestamp:    ts,
			StreamOrder:  msg.CMS,
		},
		ID:   networkid.MessageID(msgID),
		Data: msg,
		ConvertMessageFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, data mcpclient.Message) (*bridgev2.ConvertedMessage, error) {
			return c.convertMssgsMessage(ctx, portal, intent, data)
		},
	})
}

func (c *MssgsClient) enqueueIncomingEdit(msg mcpclient.Message) {
	msgID := msg.EffectiveID()
	if msgID == "" || msg.ChannelGUID == "" {
		return
	}
	c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.Message[mcpclient.Message]{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventEdit,
			PortalKey:    c.makePortalKey(msg.ChannelGUID),
			Sender:       c.makeEventSender(msg.AuthorGUID),
			OnlyExisting: true,
			Timestamp:    time.Now(),
		},
		TargetMessage: networkid.MessageID(msgID),
		Data:          msg,
		ConvertEditFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, data mcpclient.Message) (*bridgev2.ConvertedEdit, error) {
			if len(existing) == 0 {
				return nil, nil
			}
			converted, err := c.convertMssgsMessage(ctx, portal, intent, data)
			if err != nil || len(converted.Parts) == 0 {
				return nil, err
			}
			return &bridgev2.ConvertedEdit{
				ModifiedParts: []*bridgev2.ConvertedEditPart{
					converted.Parts[0].ToEditPart(existing[0]),
				},
			}, nil
		},
	})
}

// --- NetworkAPI required methods ---

func (c *MssgsClient) GetChatInfo(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	portalID := string(portal.ID)
	if strings.HasPrefix(portalID, PortalPrefixServer) {
		serverGUID := strings.TrimPrefix(portalID, PortalPrefixServer)
		c.mu.RLock()
		srv, ok := c.servers[serverGUID]
		c.mu.RUnlock()
		name := "mssgs Server"
		if ok && srv.Name != "" {
			name = srv.Name
		} else if meta, _ := portal.Metadata.(*PortalMetadata); meta != nil && meta.ServerName != "" {
			name = meta.ServerName
		}
		return &bridgev2.ChatInfo{
			Name: ptr.Ptr(name),
			Type: ptr.Ptr(database.RoomTypeSpace),
		}, nil
	}

	if strings.HasPrefix(portalID, PortalPrefixDMRequest) {
		reqID := strings.TrimPrefix(portalID, PortalPrefixDMRequest)
		c.mu.RLock()
		req, ok := c.dmRequests[reqID]
		c.mu.RUnlock()
		meta, _ := portal.Metadata.(*PortalMetadata)
		senderGUID := ""
		if ok {
			senderGUID = req.EffectiveUserGUID()
		} else if meta != nil {
			senderGUID = meta.OtherUserGUID
		}
		members := bridgev2.ChatMemberMap{}
		members.Set(bridgev2.ChatMember{
			EventSender: c.makeEventSender(string(c.GetUserID())),
			Membership:  event.MembershipJoin,
		})
		var otherID networkid.UserID
		if senderGUID != "" {
			otherID = networkid.UserID(senderGUID)
			members.Set(bridgev2.ChatMember{
				EventSender: bridgev2.EventSender{Sender: otherID},
				Membership:  event.MembershipJoin,
			})
		}
		return &bridgev2.ChatInfo{
			Type:           ptr.Ptr(database.RoomTypeDM),
			MessageRequest: ptr.Ptr(true),
			Members: &bridgev2.ChatMemberList{
				IsFull:      true,
				OtherUserID: otherID,
				MemberMap:   members,
			},
		}, nil
	}

	channelGUID := portalID
	c.mu.RLock()
	ch, ok := c.channels[channelGUID]
	c.mu.RUnlock()
	if !ok && c.mcp != nil {
		if list, err := c.mcp.ListChannels(ctx); err == nil {
			c.mu.Lock()
			for _, item := range list {
				c.channels[item.ChannelGUID] = item
				if item.ChannelGUID == channelGUID {
					ch = item
					ok = true
				}
			}
			c.mu.Unlock()
		}
	}
	if !ok {
		meta, _ := portal.Metadata.(*PortalMetadata)
		ch = mcpclient.Channel{
			ChannelGUID: channelGUID,
			Type:        "dm",
		}
		if meta != nil {
			if meta.ChannelType != "" {
				ch.Type = meta.ChannelType
			}
			ch.Name = meta.ChannelName
			ch.ServerName = meta.ServerName
			ch.ServerGUID = meta.ServerGUID
		}
	}
	return c.buildChatInfo(ctx, ch), nil
}

func (c *MssgsClient) fetchProfileCached(ctx context.Context, userGUID string) (*mcpclient.Profile, error) {
	c.mu.RLock()
	if p, ok := c.profileCache[userGUID]; ok {
		c.mu.RUnlock()
		return p, nil
	}
	c.mu.RUnlock()

	if c.mcp == nil {
		return nil, errors.New("mcp client not initialized")
	}
	p, err := c.mcp.GetProfile(ctx, userGUID)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	c.profileCache[userGUID] = p
	c.mu.Unlock()
	return p, nil
}

func (c *MssgsClient) profileToUserInfo(p *mcpclient.Profile) *bridgev2.UserInfo {
	name := p.DisplayName
	if name == "" {
		name = p.Username
	}
	uinfo := &bridgev2.UserInfo{
		Name:  ptr.Ptr(name),
		IsBot: ptr.Ptr(p.IsBot),
	}
	if p.Username != "" {
		uinfo.Identifiers = []string{"mssgs:" + p.Username}
	}
	if p.AvatarURL != "" {
		avatarURL := p.AvatarURL
		uinfo.Avatar = &bridgev2.Avatar{
			ID: networkid.AvatarID(avatarURL),
			Get: func(ctx context.Context) ([]byte, error) {
				data, _, _, err := c.downloadAsset(ctx, avatarURL)
				return data, err
			},
		}
	}
	return uinfo
}

func (c *MssgsClient) GetUserInfo(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	uid := string(ghost.ID)
	if p, err := c.fetchProfileCached(ctx, uid); err == nil && p != nil {
		return c.profileToUserInfo(p), nil
	}
	return &bridgev2.UserInfo{
		Name: ptr.Ptr(uid),
	}, nil
}

func (c *MssgsClient) GetCapabilities(_ context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	maxFileSize := int64(25 * 1024 * 1024)
	c.mu.RLock()
	if c.account != nil && c.account.UploadLimitBytes > 0 {
		maxFileSize = c.account.UploadLimitBytes
	}
	c.mu.RUnlock()

	isDM := portal != nil && portal.RoomType == database.RoomTypeDM
	isDMReq := portal != nil && strings.HasPrefix(string(portal.ID), PortalPrefixDMRequest)

	rf := &event.RoomFeatures{
		ID: "mssgs-v2",
		Formatting: event.FormattingFeatureMap{
			event.FmtBold:          event.CapLevelFullySupported,
			event.FmtItalic:        event.CapLevelFullySupported,
			event.FmtStrikethrough: event.CapLevelFullySupported,
			event.FmtInlineCode:    event.CapLevelFullySupported,
			event.FmtCodeBlock:     event.CapLevelFullySupported,
			event.FmtBlockquote:    event.CapLevelFullySupported,
			event.FmtInlineLink:    event.CapLevelFullySupported,
			event.FmtUserLink:      event.CapLevelFullySupported,
		},
		File: event.FileFeatureMap{
			event.MsgImage: {
				MimeTypes: map[string]event.CapabilitySupportLevel{"*/*": event.CapLevelFullySupported},
				Caption:   event.CapLevelFullySupported,
				MaxSize:   maxFileSize,
			},
			event.MsgVideo: {
				MimeTypes: map[string]event.CapabilitySupportLevel{"*/*": event.CapLevelFullySupported},
				Caption:   event.CapLevelFullySupported,
				MaxSize:   maxFileSize,
			},
			event.MsgAudio: {
				MimeTypes: map[string]event.CapabilitySupportLevel{"*/*": event.CapLevelFullySupported},
				Caption:   event.CapLevelFullySupported,
				MaxSize:   maxFileSize,
			},
			event.MsgFile: {
				MimeTypes: map[string]event.CapabilitySupportLevel{"*/*": event.CapLevelFullySupported},
				Caption:   event.CapLevelFullySupported,
				MaxSize:   maxFileSize,
			},
		},
		MaxTextLength:       4000,
		LocationMessage:     event.CapLevelPartialSupport,
		Reply:               event.CapLevelFullySupported,
		Edit:                event.CapLevelFullySupported,
		Delete:              event.CapLevelFullySupported,
		Reaction:            event.CapLevelFullySupported,
		ReactionCount:       20,
		ReadReceipts:        true,
		TypingNotifications: true,
		BlockUser:           isDM && !isDMReq,
		DeleteChat:          isDMReq,
	}
	if isDMReq {
		rf.ID = "mssgs-v2-dmreq"
		rf.MessageRequest = &event.MessageRequestFeatures{
			AcceptWithButton: event.CapLevelFullySupported,
		}
	} else if !isDM {
		rf.ID = "mssgs-v2-channel"
		rf.State = event.StateFeatureMap{
			event.StateRoomName.Type: {Level: event.CapLevelPartialSupport},
		}
	}
	return rf
}

// --- Matrix -> mssgs handlers ---

func (c *MssgsClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil, fmt.Errorf("mssgs MCP server is not connected")
	}

	portalID := string(msg.Portal.ID)
	if strings.HasPrefix(portalID, PortalPrefixDMRequest) {
		return nil, fmt.Errorf("accept this mssgs DM request first before sending messages")
	}
	if strings.HasPrefix(portalID, PortalPrefixServer) {
		return nil, fmt.Errorf("cannot send messages directly to a server space")
	}

	channelGUID := portalID
	params := mcpclient.SendMessageParams{
		ChannelGUID: channelGUID,
	}
	if msg.ReplyTo != nil {
		params.ReplyTo = string(msg.ReplyTo.ID)
	}
	if msg.Content.Mentions != nil {
		for _, mxid := range msg.Content.Mentions.UserIDs {
			if uid, ok := c.UserLogin.Bridge.Matrix.ParseGhostMXID(mxid); ok && uid != "" {
				params.MentionUser = string(uid)
				break
			}
		}
	}

	switch msg.Content.MsgType {
	case event.MsgText, event.MsgNotice, event.MsgEmote:
		params.Content = matrixContentToMarkdown(msg.Content)

	case event.MsgLocation:
		body := msg.Content.Body
		if msg.Content.GeoURI != "" {
			if body != "" {
				body += " (" + msg.Content.GeoURI + ")"
			} else {
				body = msg.Content.GeoURI
			}
		}
		params.Content = body

	case event.MsgImage, event.MsgVideo, event.MsgAudio, event.MsgFile:
		data, err := c.UserLogin.Bridge.Bot.DownloadMedia(ctx, msg.Content.URL, msg.Content.File)
		if err != nil {
			return nil, fmt.Errorf("failed to download Matrix media: %w", err)
		}
		c.mu.RLock()
		limit := int64(25 * 1024 * 1024)
		if c.account != nil && c.account.UploadLimitBytes > 0 {
			limit = c.account.UploadLimitBytes
		}
		c.mu.RUnlock()
		if int64(len(data)) > limit {
			return nil, fmt.Errorf("attachment is %.1f MB, exceeding your mssgs upload limit of %.1f MB", float64(len(data))/(1024*1024), float64(limit)/(1024*1024))
		}
		fileName := msg.Content.FileName
		if fileName == "" {
			fileName = msg.Content.Body
		}
		if fileName == "" {
			fileName = "attachment"
		}
		mimeType := ""
		if msg.Content.Info != nil {
			mimeType = msg.Content.Info.MimeType
		}
		if mimeType == "" {
			mimeType = http.DetectContentType(data)
		}
		params.Attachments = []mcpclient.OutgoingAttachment{{
			Data: base64.StdEncoding.EncodeToString(data),
			Name: fileName,
			Type: mimeType,
		}}
		if msg.Content.FileName != "" && msg.Content.Body != "" && msg.Content.Body != msg.Content.FileName {
			params.Content = matrixContentToMarkdown(msg.Content)
		}

	default:
		return nil, fmt.Errorf("unsupported Matrix message type %q", msg.Content.MsgType)
	}

	resp, err := c.mcp.SendMessage(ctx, params)
	if err != nil {
		return nil, err
	}

	msgID := resp.MessageID
	cms := resp.CMS
	if cms == 0 {
		cms = time.Now().UnixMilli()
	}
	if msgID == "" {
		msgID = fmt.Sprintf("local-%d-%s", cms, msg.Event.ID)
	}
	c.markRecentlySent(msgID)

	c.mu.Lock()
	if cms > c.lastSeenCMS[channelGUID] {
		c.lastSeenCMS[channelGUID] = cms
	}
	c.mu.Unlock()

	return &bridgev2.MatrixMessageResponse{
		DB: &database.Message{
			ID:        networkid.MessageID(msgID),
			SenderID:  c.GetUserID(),
			Timestamp: time.UnixMilli(cms),
			Metadata:  &MessageMetadata{CMS: cms},
		},
		StreamOrder: cms,
	}, nil
}

func (c *MssgsClient) HandleMatrixEdit(ctx context.Context, msg *bridgev2.MatrixEdit) error {
	if c.mcp == nil || !c.IsLoggedIn() {
		return fmt.Errorf("mssgs MCP server is not connected")
	}
	return c.mcp.EditMessage(ctx, string(msg.Portal.ID), string(msg.EditTarget.ID), matrixContentToMarkdown(msg.Content))
}

func (c *MssgsClient) HandleMatrixMessageRemove(ctx context.Context, msg *bridgev2.MatrixMessageRemove) error {
	if c.mcp == nil || !c.IsLoggedIn() {
		return fmt.Errorf("mssgs MCP server is not connected")
	}
	return c.mcp.DeleteMessage(ctx, string(msg.Portal.ID), string(msg.TargetMessage.ID))
}

func (c *MssgsClient) PreHandleMatrixReaction(_ context.Context, msg *bridgev2.MatrixReaction) (bridgev2.MatrixReactionPreResponse, error) {
	emoji := variationselector.FullyQualify(msg.Content.RelatesTo.Key)
	return bridgev2.MatrixReactionPreResponse{
		SenderID:     c.GetUserID(),
		EmojiID:      networkid.EmojiID(emoji),
		Emoji:        emoji,
		MaxReactions: 20,
	}, nil
}

func (c *MssgsClient) HandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (*database.Reaction, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil, fmt.Errorf("mssgs MCP server is not connected")
	}
	emoji := msg.PreHandleResp.Emoji
	if err := c.mcp.AddReaction(ctx, string(msg.Portal.ID), string(msg.TargetMessage.ID), emoji); err != nil {
		return nil, err
	}
	return &database.Reaction{
		EmojiID: msg.PreHandleResp.EmojiID,
		Emoji:   emoji,
	}, nil
}

func (c *MssgsClient) HandleMatrixReactionRemove(ctx context.Context, msg *bridgev2.MatrixReactionRemove) error {
	if c.mcp == nil || !c.IsLoggedIn() {
		return fmt.Errorf("mssgs MCP server is not connected")
	}
	emoji := msg.TargetReaction.Emoji
	if emoji == "" {
		emoji = string(msg.TargetReaction.EmojiID)
	}
	return c.mcp.RemoveReaction(ctx, string(msg.Portal.ID), string(msg.TargetReaction.MessageID), emoji)
}

func (c *MssgsClient) HandleMatrixTyping(ctx context.Context, msg *bridgev2.MatrixTyping) error {
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil
	}
	pid := string(msg.Portal.ID)
	if strings.HasPrefix(pid, PortalPrefixDMRequest) || strings.HasPrefix(pid, PortalPrefixServer) {
		return nil
	}
	if msg.IsTyping {
		return c.mcp.SetTyping(ctx, pid)
	}
	return c.mcp.StopTyping(ctx, pid)
}

func (c *MssgsClient) HandleMatrixReadReceipt(ctx context.Context, msg *bridgev2.MatrixReadReceipt) error {
	if c.mcp == nil || !c.IsLoggedIn() || msg.Implicit {
		return nil
	}
	channelGUID := string(msg.Portal.ID)
	if strings.HasPrefix(channelGUID, PortalPrefixDMRequest) || strings.HasPrefix(channelGUID, PortalPrefixServer) {
		return nil
	}
	c.mu.Lock()
	last := c.lastMarkRead[channelGUID]
	if time.Since(last) < 3*time.Second {
		c.mu.Unlock()
		return nil
	}
	c.lastMarkRead[channelGUID] = time.Now()
	c.mu.Unlock()

	return c.mcp.MarkChannelRead(ctx, channelGUID)
}

// --- ChatViewingNetworkAPI (enter_dm_chat / leave_dm_chat) ---

func (c *MssgsClient) HandleMatrixViewingChat(ctx context.Context, msg *bridgev2.MatrixViewingChat) error {
	if c.mcp == nil || !c.IsLoggedIn() || !c.Main.Config.WantSyncViewingChat() {
		return nil
	}
	var nextDM string
	if msg.Portal != nil && msg.Portal.RoomType == database.RoomTypeDM && !strings.HasPrefix(string(msg.Portal.ID), PortalPrefixDMRequest) {
		nextDM = string(msg.Portal.ID)
	}

	c.mu.Lock()
	prevDM := c.viewingChannel
	c.viewingChannel = nextDM
	c.mu.Unlock()

	if prevDM != "" && prevDM != nextDM {
		_ = c.mcp.LeaveDMChat(ctx, prevDM)
	}
	if nextDM != "" {
		return c.mcp.EnterDMChat(ctx, nextDM)
	}
	return nil
}

// --- MuteHandlingNetworkAPI (mute_channel / unmute_channel) ---

func (c *MssgsClient) HandleMute(ctx context.Context, msg *bridgev2.MatrixMute) error {
	if c.mcp == nil || !c.IsLoggedIn() {
		return fmt.Errorf("mssgs MCP server is not connected")
	}
	channelGUID := string(msg.Portal.ID)
	if strings.HasPrefix(channelGUID, PortalPrefixDMRequest) || strings.HasPrefix(channelGUID, PortalPrefixServer) {
		return nil
	}
	if !msg.Content.IsMuted() {
		if err := c.mcp.UnmuteChannel(ctx, channelGUID); err != nil {
			return err
		}
		c.mu.Lock()
		delete(c.mutedChannels, channelGUID)
		c.mu.Unlock()
		return nil
	}
	minutes := 0
	until := msg.Content.GetMutedUntilTime()
	if until.Before(event.MutedForever) {
		dur := time.Until(until)
		if dur > 0 {
			minutes = int(math.Ceil(dur.Minutes()))
			if minutes < 1 {
				minutes = 1
			}
		}
	}
	if err := c.mcp.MuteChannel(ctx, channelGUID, minutes); err != nil {
		return err
	}
	c.mu.Lock()
	c.mutedChannels[channelGUID] = until
	c.mu.Unlock()
	return nil
}

// --- UserBlockingNetworkAPI (block_user / unblock_user) ---

func (c *MssgsClient) HandleMatrixBlockUser(ctx context.Context, msg *bridgev2.MatrixBlockUser) error {
	if c.mcp == nil || !c.IsLoggedIn() {
		return fmt.Errorf("mssgs MCP server is not connected")
	}
	targetGUID := string(msg.Portal.OtherUserID)
	if targetGUID == "" {
		if meta, _ := msg.Portal.Metadata.(*PortalMetadata); meta != nil {
			targetGUID = meta.OtherUserGUID
		}
	}
	if targetGUID == "" {
		return fmt.Errorf("cannot determine mssgs user_guid for this portal")
	}
	if msg.Content.Block {
		if err := c.mcp.BlockUser(ctx, targetGUID); err != nil {
			return err
		}
		c.mu.Lock()
		c.blockedUsers[targetGUID] = true
		c.mu.Unlock()
		return nil
	}
	if err := c.mcp.UnblockUser(ctx, targetGUID); err != nil {
		return err
	}
	c.mu.Lock()
	delete(c.blockedUsers, targetGUID)
	c.mu.Unlock()
	return nil
}

// --- MessageRequestAcceptingNetworkAPI & DeleteChatHandlingNetworkAPI (DM requests) ---

func (c *MssgsClient) HandleMatrixAcceptMessageRequest(ctx context.Context, msg *bridgev2.MatrixAcceptMessageRequest) error {
	if c.mcp == nil || !c.IsLoggedIn() {
		return fmt.Errorf("mssgs MCP server is not connected")
	}
	portalID := string(msg.Portal.ID)
	if !strings.HasPrefix(portalID, PortalPrefixDMRequest) {
		return nil
	}
	reqID := strings.TrimPrefix(portalID, PortalPrefixDMRequest)
	if err := c.mcp.AcceptDMRequest(ctx, reqID); err != nil {
		return err
	}
	go c.syncAll(c.Main.br.BackgroundCtx, false)
	return nil
}

func (c *MssgsClient) HandleMatrixDeleteChat(ctx context.Context, msg *bridgev2.MatrixDeleteChat) error {
	if c.mcp == nil || !c.IsLoggedIn() {
		return fmt.Errorf("mssgs MCP server is not connected")
	}
	portalID := string(msg.Portal.ID)
	if strings.HasPrefix(portalID, PortalPrefixDMRequest) {
		reqID := strings.TrimPrefix(portalID, PortalPrefixDMRequest)
		if err := c.mcp.DenyDMRequest(ctx, reqID); err != nil {
			return err
		}
		c.mu.Lock()
		delete(c.dmRequests, reqID)
		c.mu.Unlock()
		return nil
	}
	return fmt.Errorf("deleting existing mssgs channels is not supported via Beeper")
}

// --- ContactListing / UserSearching / IdentifierResolving / GhostDMCreating ---

func (c *MssgsClient) buildContactResponse(ctx context.Context, userGUID, fallbackName string, includeChat bool) *bridgev2.ResolveIdentifierResponse {
	uid := networkid.UserID(userGUID)
	ghost, _ := c.UserLogin.Bridge.GetGhostByID(ctx, uid)
	var uinfo *bridgev2.UserInfo
	if p, err := c.fetchProfileCached(ctx, userGUID); err == nil && p != nil {
		uinfo = c.profileToUserInfo(p)
	} else if fallbackName != "" {
		uinfo = &bridgev2.UserInfo{
			Name:        ptr.Ptr(fallbackName),
			Identifiers: []string{"mssgs:" + fallbackName},
		}
	}
	resp := &bridgev2.ResolveIdentifierResponse{
		Ghost:    ghost,
		UserID:   uid,
		UserInfo: uinfo,
	}
	if includeChat {
		c.mu.RLock()
		chGUID := c.dmChannelByPartner[userGUID]
		ch, hasCh := c.channels[chGUID]
		c.mu.RUnlock()
		if chGUID != "" {
			chatResp := &bridgev2.CreateChatResponse{
				PortalKey: c.makePortalKey(chGUID),
			}
			if hasCh {
				chatResp.PortalInfo = c.buildChatInfo(ctx, ch)
			}
			resp.Chat = chatResp
		}
	}
	return resp
}

func (c *MssgsClient) GetContactList(ctx context.Context) ([]*bridgev2.ResolveIdentifierResponse, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil, fmt.Errorf("mssgs MCP server is not connected")
	}
	c.syncAccountAuxState(ctx)

	seen := make(map[string]bool)
	var out []*bridgev2.ResolveIdentifierResponse

	c.mu.RLock()
	friends := make([]mcpclient.Friend, 0, len(c.friendsByGUID))
	for _, f := range c.friendsByGUID {
		friends = append(friends, f)
	}
	dmPartners := make(map[string]string, len(c.dmPartnerByCh))
	for chGUID, pGUID := range c.dmPartnerByCh {
		dmPartners[pGUID] = c.channels[chGUID].Name
	}
	c.mu.RUnlock()

	for _, f := range friends {
		if f.UserGUID == "" || seen[f.UserGUID] {
			continue
		}
		seen[f.UserGUID] = true
		out = append(out, c.buildContactResponse(ctx, f.UserGUID, f.Username, true))
	}
	for pGUID, name := range dmPartners {
		if pGUID == "" || seen[pGUID] {
			continue
		}
		seen[pGUID] = true
		out = append(out, c.buildContactResponse(ctx, pGUID, name, true))
	}
	return out, nil
}

func (c *MssgsClient) SearchUsers(ctx context.Context, query string) ([]*bridgev2.ResolveIdentifierResponse, error) {
	contacts, err := c.GetContactList(ctx)
	if err != nil {
		return nil, err
	}
	q := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(query), "@"))
	if q == "" {
		return contacts, nil
	}
	var matched []*bridgev2.ResolveIdentifierResponse
	for _, item := range contacts {
		if strings.Contains(strings.ToLower(string(item.UserID)), q) {
			matched = append(matched, item)
			continue
		}
		if item.UserInfo != nil {
			if item.UserInfo.Name != nil && strings.Contains(strings.ToLower(*item.UserInfo.Name), q) {
				matched = append(matched, item)
				continue
			}
			for _, ident := range item.UserInfo.Identifiers {
				if strings.Contains(strings.ToLower(ident), q) {
					matched = append(matched, item)
					break
				}
			}
		}
	}
	return matched, nil
}

func (c *MssgsClient) ResolveIdentifier(ctx context.Context, identifier string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil, fmt.Errorf("mssgs MCP server is not connected")
	}
	clean := strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(identifier), "mssgs:"), "@")
	if clean == "" {
		return nil, fmt.Errorf("empty mssgs identifier")
	}

	var matchedGUID, matchedName string
	c.mu.RLock()
	if f, ok := c.friendsByGUID[clean]; ok {
		matchedGUID, matchedName = f.UserGUID, f.Username
	} else if uid, ok := c.friendsByName[strings.ToLower(clean)]; ok {
		matchedGUID, matchedName = uid, clean
	} else if _, ok := c.dmChannelByPartner[clean]; ok {
		matchedGUID = clean
	} else {
		for _, ch := range c.channels {
			if ch.Type == "dm" && strings.EqualFold(ch.Name, clean) {
				matchedGUID = c.dmPartnerByCh[ch.ChannelGUID]
				matchedName = ch.Name
				break
			}
		}
	}
	c.mu.RUnlock()

	// Try direct profile lookup by user_guid if not in local maps.
	if matchedGUID == "" {
		if p, err := c.fetchProfileCached(ctx, clean); err == nil && p != nil && p.UserGUID != "" {
			matchedGUID = p.UserGUID
			matchedName = p.Username
		}
	}
	if matchedGUID == "" {
		return nil, fmt.Errorf("could not find mssgs user %q among your friends or exposed DMs", identifier)
	}

	resp := c.buildContactResponse(ctx, matchedGUID, matchedName, true)
	if createChat && resp.Chat == nil {
		return nil, fmt.Errorf("no existing mssgs DM channel found with %q — open the DM once in mssgs desktop (with Access all DMs enabled) to bridge it", identifier)
	}
	return resp, nil
}

func (c *MssgsClient) CreateChatWithGhost(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.CreateChatResponse, error) {
	resp, err := c.ResolveIdentifier(ctx, string(ghost.ID), true)
	if err != nil {
		return nil, err
	}
	return resp.Chat, nil
}

// --- RoomNameHandlingNetworkAPI (update_channel for managed servers) ---

func (c *MssgsClient) HandleMatrixRoomName(ctx context.Context, msg *bridgev2.MatrixRoomName) (bool, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return false, fmt.Errorf("mssgs MCP server is not connected")
	}
	meta, _ := msg.Portal.Metadata.(*PortalMetadata)
	if meta == nil || meta.ServerGUID == "" || meta.ChannelType == "dm" {
		return false, fmt.Errorf("renaming is only supported on managed mssgs server channels")
	}
	newName := strings.TrimPrefix(strings.TrimSpace(msg.Content.Name), "#")
	if newName == "" {
		return false, fmt.Errorf("channel name cannot be empty")
	}
	if err := c.mcp.UpdateChannel(ctx, meta.ServerGUID, string(msg.Portal.ID), newName); err != nil {
		return false, err
	}
	msg.Portal.Name = "#" + newName
	msg.Portal.NameSet = true
	meta.ChannelName = newName
	return true, nil
}

// --- MediaResolvingNetworkAPI & ViewLimitedMediaHandlingNetworkAPI (one-view attachments) ---

func (c *MssgsClient) ResolveMedia(ctx context.Context, portal *bridgev2.Portal, msg *database.Message, unresolvedMedia jsontext.Value) (*bridgev2.ResolvedMedia, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil, fmt.Errorf("mssgs MCP server is not connected")
	}
	var payload struct {
		ChannelGUID string `json:"channel_guid"`
		MessageID   string `json:"message_id"`
	}
	_ = json.Unmarshal(unresolvedMedia, &payload)
	if payload.ChannelGUID == "" {
		payload.ChannelGUID = string(portal.ID)
	}
	if payload.MessageID == "" {
		payload.MessageID = string(msg.ID)
	}

	res, err := c.mcp.OpenOneViewAttachment(ctx, payload.ChannelGUID, payload.MessageID)
	if err != nil {
		return nil, fmt.Errorf("failed to open mssgs view-once attachment: %w", err)
	}
	data, err := os.ReadFile(res.EffectivePath())
	if err != nil {
		return nil, fmt.Errorf("failed to read downloaded view-once file: %w", err)
	}

	mimeType := firstNonEmpty(res.MimeType, res.Mimetype)
	if mimeType == "" || mimeType == "application/octet-stream" {
		mimeType = http.DetectContentType(data)
	}
	fileName := firstNonEmpty(res.FileName, res.Name, filepath.Base(res.EffectivePath()))
	if fileName == "" || fileName == "." {
		fileName = "view-once"
	}

	var intent bridgev2.MatrixAPI = c.UserLogin.Bridge.Bot
	if msg.SenderID != "" && msg.SenderID != c.GetUserID() {
		if ghost, err := c.UserLogin.Bridge.GetGhostByID(ctx, msg.SenderID); err == nil && ghost != nil {
			intent = ghost.Intent
		}
	}
	mxc, encFile, err := intent.UploadMedia(ctx, portal.MXID, data, fileName, mimeType)
	if err != nil {
		return nil, fmt.Errorf("failed to upload view-once media to Matrix: %w", err)
	}

	info := &event.FileInfo{
		MimeType: mimeType,
		Size:     len(data),
	}
	msgType := event.MsgImage
	if strings.HasPrefix(mimeType, "video/") {
		msgType = event.MsgVideo
	} else if w, h := decodeImageDimensions(data); w > 0 && h > 0 {
		info.Width = w
		info.Height = h
	}

	if meta, ok := msg.Metadata.(*MessageMetadata); ok && meta != nil {
		meta.OneViewOpened = true
	}

	return &bridgev2.ResolvedMedia{
		Edit: &bridgev2.ConvertedEditPart{
			Part: msg,
			Type: event.EventMessage,
			Content: &event.MessageEventContent{
				MsgType:  msgType,
				Body:     fileName,
				FileName: fileName,
				URL:      mxc,
				File:     encFile,
				Info:     info,
				BeeperViewLimited: &event.BeeperViewLimitedMedia{
					Type:  "count",
					Count: 1,
				},
			},
		},
	}, nil
}

func (c *MssgsClient) HandleMatrixViewLimitedMedia(ctx context.Context, msg *bridgev2.MatrixViewLimitedMedia) error {
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil
	}
	if meta, ok := msg.Message.Metadata.(*MessageMetadata); ok && meta != nil && meta.OneViewOpened {
		return nil
	}
	// If the media wasn't already opened via ResolveMedia, mark it opened on mssgs now.
	_, err := c.mcp.OpenOneViewAttachment(ctx, string(msg.Portal.ID), string(msg.Message.ID))
	return err
}

// --- Backfill ---

func (c *MssgsClient) GetBackfillMaxBatchCount(_ context.Context, _ *bridgev2.Portal, _ *database.BackfillTask) int {
	return 1
}

func (c *MssgsClient) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (*bridgev2.FetchMessagesResponse, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil, fmt.Errorf("mssgs MCP server is not connected")
	}
	portalID := string(params.Portal.ID)
	if strings.HasPrefix(portalID, PortalPrefixServer) || strings.HasPrefix(portalID, PortalPrefixDMRequest) {
		return &bridgev2.FetchMessagesResponse{HasMore: false, Forward: params.Forward}, nil
	}

	limit := params.Count
	if limit <= 0 || limit > 200 {
		limit = c.Main.Config.BackfillLimit
	}
	if limit <= 0 {
		limit = 50
	}

	resp, err := c.mcp.ReadChannel(ctx, portalID, limit)
	if err != nil {
		return nil, err
	}

	var readUpTo time.Time
	if stamp, err := c.mcp.GetChannelStamp(ctx, portalID); err == nil && stamp != nil && stamp.ConfirmedTimestamp > 0 {
		readUpTo = time.UnixMilli(stamp.ConfirmedTimestamp)
	}

	var anchorCMS int64
	if params.AnchorMessage != nil {
		if meta, ok := params.AnchorMessage.Metadata.(*MessageMetadata); ok && meta != nil && meta.CMS > 0 {
			anchorCMS = meta.CMS
		} else {
			anchorCMS = params.AnchorMessage.Timestamp.UnixMilli()
		}
	}

	var out []*bridgev2.BackfillMessage
	for _, msg := range resp.Messages {
		if anchorCMS > 0 {
			if params.Forward && msg.CMS <= anchorCMS {
				continue
			}
			if !params.Forward && msg.CMS >= anchorCMS {
				continue
			}
		}
		sender := c.makeEventSender(msg.AuthorGUID)
		var intent bridgev2.MatrixAPI
		if sender.IsFromMe {
			intent = c.UserLogin.Bridge.Bot
		} else {
			ghost, err := c.UserLogin.Bridge.GetGhostByID(ctx, sender.Sender)
			if err != nil {
				c.UserLogin.Log.Warn().Err(err).Str("author_guid", msg.AuthorGUID).Msg("Failed to get ghost for backfill message")
				continue
			}
			intent = ghost.Intent
		}
		converted, err := c.convertMssgsMessage(ctx, params.Portal, intent, msg)
		if err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("msg_id", msg.EffectiveID()).Msg("Failed to convert backfill message")
			continue
		}
		ts := time.Now()
		if msg.CMS > 0 {
			ts = time.UnixMilli(msg.CMS)
		}
		out = append(out, &bridgev2.BackfillMessage{
			ConvertedMessage: converted,
			Sender:           sender,
			ID:               networkid.MessageID(msg.EffectiveID()),
			Timestamp:        ts,
			StreamOrder:      msg.CMS,
		})
		c.mu.Lock()
		if msg.CMS > c.lastSeenCMS[portalID] {
			c.lastSeenCMS[portalID] = msg.CMS
		}
		c.mu.Unlock()
	}

	return &bridgev2.FetchMessagesResponse{
		Messages:                out,
		HasMore:                 false,
		Forward:                 params.Forward,
		UpdateBackfillTask:      params.Forward && params.AnchorMessage == nil,
		ReadUpTo:                readUpTo,
		AggressiveDeduplication: true,
	}, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
