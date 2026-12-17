package connector

import (
	"cmp"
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
	"slices"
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
	"maunium.net/go/mautrix/id"

	"github.com/DeviaVir/mssgs-bridge/pkg/mcpclient"
)

const (
	profileCacheTTL      = 30 * time.Minute
	maxOneViewFileBytes  = 50 * 1024 * 1024
	maxSeenMsgIDsPerChan = 500
)

type cachedProfile struct {
	profile   *mcpclient.Profile
	fetchedAt time.Time
}

type MssgsClient struct {
	Main      *MssgsConnector
	UserLogin *bridgev2.UserLogin
	Meta      *UserLoginMetadata

	mcp       *mcpclient.Client
	assetHTTP *http.Client

	account  atomic.Pointer[mcpclient.Account]
	loggedIn atomic.Bool
	syncMu   sync.Mutex // serializes syncAll across poller, SSE list_changed, and !mssgs sync

	mu                 sync.RWMutex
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
	reconciledCMS      map[string]int64
	observedCMS        map[string]int64
	seenMsgIDs         map[string]map[string]int64
	lastConfirmedRead  map[string]int64
	subscribed         map[string]bool
	bridgeOwnedSubs    map[string]bool
	channelActivity    map[string]time.Time
	recentlySent       map[string]time.Time
	recentlySentCMS    map[string]time.Time
	inflightSends      map[string][]*inflightSend
	recentlyEdited     map[string]recentEdit
	lastMarkRead       map[string]time.Time
	profileCache       map[string]cachedProfile
	customEmojis       map[string]map[string]mcpclient.CustomEmoji
	emojiMXCCache      map[string]id.ContentURIString
	pinnedEvents       map[string][]id.EventID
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
	_ bridgev2.RoomAvatarHandlingNetworkAPI      = (*MssgsClient)(nil)
	_ bridgev2.MediaResolvingNetworkAPI          = (*MssgsClient)(nil)
	_ bridgev2.ViewLimitedMediaHandlingNetworkAPI = (*MssgsClient)(nil)
	_ bridgev2.StickerImportingNetworkAPI        = (*MssgsClient)(nil)
)

func NewMssgsClient(main *MssgsConnector, login *bridgev2.UserLogin, meta *UserLoginMetadata) *MssgsClient {
	return &MssgsClient{
		Main:      main,
		UserLogin: login,
		Meta:      meta,
		assetHTTP: newSafeAssetHTTPClient(),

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
		reconciledCMS:      make(map[string]int64),
		observedCMS:        make(map[string]int64),
		seenMsgIDs:         make(map[string]map[string]int64),
		lastConfirmedRead:  make(map[string]int64),
		subscribed:         make(map[string]bool),
		bridgeOwnedSubs:    make(map[string]bool),
		channelActivity:    make(map[string]time.Time),
		recentlySent:       make(map[string]time.Time),
		recentlySentCMS:    make(map[string]time.Time),
		inflightSends:      make(map[string][]*inflightSend),
		recentlyEdited:     make(map[string]recentEdit),
		lastMarkRead:       make(map[string]time.Time),
		profileCache:       make(map[string]cachedProfile),
		customEmojis:       make(map[string]map[string]mcpclient.CustomEmoji),
		emojiMXCCache:      make(map[string]id.ContentURIString),
		pinnedEvents:       make(map[string][]id.EventID),
	}
}

func (c *MssgsClient) GetUserID() networkid.UserID {
	if acc := c.account.Load(); acc != nil && acc.UserGUID != "" {
		return networkid.UserID(acc.UserGUID)
	}
	if c.Meta != nil && c.Meta.UserGUID != "" {
		return networkid.UserID(c.Meta.UserGUID)
	}
	return networkid.UserID(c.UserLogin.ID)
}

func (c *MssgsClient) currentUsername() string {
	if acc := c.account.Load(); acc != nil && acc.Username != "" {
		return acc.Username
	}
	if c.Meta != nil {
		return c.Meta.Username
	}
	return ""
}

func (c *MssgsClient) currentUploadLimit() int64 {
	if acc := c.account.Load(); acc != nil && acc.UploadLimitBytes > 0 {
		return acc.UploadLimitBytes
	}
	return 25 * 1024 * 1024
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

	token, err := c.Meta.ResolveToken(c.Main.Config.AllowedTokenDirs)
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
	validatedURL, err := ValidateMCPURL(mcpURL, c.Main.Config.AllowedMCPHosts)
	if err != nil {
		c.loggedIn.Store(false)
		c.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      "mssgs-mcp-url-disallowed",
			Message:    err.Error(),
		})
		return
	}
	c.mcp = mcpclient.New(validatedURL, token)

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

		// P0 guard: refuse to silently hijack another mssgs account if the desktop app switched users.
		expectedGUID := string(c.UserLogin.ID)
		if c.Meta != nil && c.Meta.UserGUID != "" {
			expectedGUID = c.Meta.UserGUID
		}
		if expectedGUID != "" && acc.UserGUID != expectedGUID {
			c.loggedIn.Store(false)
			log.Error().
				Str("expected_user_guid", expectedGUID).
				Str("actual_user_guid", acc.UserGUID).
				Str("actual_username", acc.Username).
				Msg("Local mssgs desktop app is signed into a different account; refusing to sync")
			c.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent:         status.StateBadCredentials,
				Error:              "mssgs-account-mismatch",
				Message:            fmt.Sprintf("Local mssgs desktop app is signed in as %s (%s), but this bridge login belongs to %s. Switch accounts in mssgs or relogin.", acc.Username, acc.UserGUID, expectedGUID),
				BlockAutoReconnect: true,
			})
			select {
			case <-ctx.Done():
				return
			case <-time.After(30 * time.Second):
			}
			continue
		}

		backoff = 2 * time.Second
		accCopy := *acc
		c.account.Store(&accCopy)

		c.mu.Lock()
		c.subscribed = make(map[string]bool)
		c.bridgeOwnedSubs = make(map[string]bool)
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

type auxDiff struct {
	changedMuteChannels map[string]bool
	changedBlockedUsers map[string]bool
	changedServers      map[string]bool
}

func (c *MssgsClient) syncAccountAuxState(ctx context.Context) auxDiff {
	diff := auxDiff{
		changedMuteChannels: make(map[string]bool),
		changedBlockedUsers: make(map[string]bool),
		changedServers:      make(map[string]bool),
	}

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
			if s.ServerGUID == "" {
				continue
			}
			prev, existed := c.servers[s.ServerGUID]
			c.servers[s.ServerGUID] = s
			if existed && (prev.Name != s.Name || prev.Icon != s.Icon) {
				diff.changedServers[s.ServerGUID] = true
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
		for chGUID, t := range newCh {
			if prev, ok := c.mutedChannels[chGUID]; !ok || !prev.Equal(t) {
				diff.changedMuteChannels[chGUID] = true
			}
		}
		for chGUID := range c.mutedChannels {
			if _, ok := newCh[chGUID]; !ok {
				diff.changedMuteChannels[chGUID] = true
			}
		}
		for srvGUID, t := range newSrv {
			if prev, ok := c.mutedServers[srvGUID]; !ok || !prev.Equal(t) {
				for chGUID, ch := range c.channels {
					if ch.ServerGUID == srvGUID {
						diff.changedMuteChannels[chGUID] = true
					}
				}
			}
		}
		for srvGUID := range c.mutedServers {
			if _, ok := newSrv[srvGUID]; !ok {
				for chGUID, ch := range c.channels {
					if ch.ServerGUID == srvGUID {
						diff.changedMuteChannels[chGUID] = true
					}
				}
			}
		}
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
		for uid := range newBlocked {
			if !c.blockedUsers[uid] {
				diff.changedBlockedUsers[uid] = true
			}
		}
		for uid := range c.blockedUsers {
			if !newBlocked[uid] {
				diff.changedBlockedUsers[uid] = true
			}
		}
		c.blockedUsers = newBlocked
		c.mu.Unlock()
	}

	return diff
}

// ensureSubscribed subscribes to a channel, adaptively evicting the least-recently-active
// bridge-owned non-viewed channel if mssgs reports its user-account subscription slot limit is full.
func (c *MssgsClient) ensureSubscribed(ctx context.Context, ch mcpclient.Channel) {
	c.mu.RLock()
	already := c.subscribed[ch.ChannelGUID]
	c.mu.RUnlock()
	if already {
		return
	}

	if err := c.mcp.SubscribeChannel(ctx, ch.ChannelGUID); err == nil {
		c.mu.Lock()
		c.subscribed[ch.ChannelGUID] = true
		c.bridgeOwnedSubs[ch.ChannelGUID] = true
		if c.channelActivity[ch.ChannelGUID].IsZero() {
			c.channelActivity[ch.ChannelGUID] = time.Now()
		}
		c.mu.Unlock()
		return
	}

	// Only evict an idle lower-priority channel when promoting a viewed chat or a DM.
	c.mu.RLock()
	isViewed := c.viewingChannel == ch.ChannelGUID
	var victim string
	var oldest time.Time
	for subCh := range c.bridgeOwnedSubs {
		if subCh == ch.ChannelGUID || subCh == c.viewingChannel {
			continue
		}
		subMeta := c.channels[subCh]
		// Never evict a DM to make room for a community channel.
		if ch.Type != "dm" && subMeta.Type == "dm" {
			continue
		}
		act := c.channelActivity[subCh]
		if victim == "" || act.Before(oldest) {
			victim = subCh
			oldest = act
		}
	}
	c.mu.RUnlock()

	if victim == "" || (!isViewed && ch.Type != "dm") {
		return
	}

	if err := c.mcp.UnsubscribeChannel(ctx, victim); err == nil {
		c.mu.Lock()
		delete(c.subscribed, victim)
		delete(c.bridgeOwnedSubs, victim)
		c.mu.Unlock()
		if err := c.mcp.SubscribeChannel(ctx, ch.ChannelGUID); err == nil {
			c.mu.Lock()
			c.subscribed[ch.ChannelGUID] = true
			c.bridgeOwnedSubs[ch.ChannelGUID] = true
			c.channelActivity[ch.ChannelGUID] = time.Now()
			c.mu.Unlock()
			c.UserLogin.Log.Debug().
				Str("evicted", victim).
				Str("subscribed", ch.ChannelGUID).
				Msg("Rotated mssgs live subscription slot")
		}
	}
}

func (c *MssgsClient) syncAll(ctx context.Context, isInitial bool) {
	c.syncMu.Lock()
	defer c.syncMu.Unlock()

	log := c.UserLogin.Log
	diff := c.syncAccountAuxState(ctx)

	if isInitial {
		c.refreshCustomEmojis(ctx)
	}

	// Emit live server space updates when a managed server's name or icon changed.
	for srvGUID := range diff.changedServers {
		c.mu.RLock()
		srv := c.servers[srvGUID]
		c.mu.RUnlock()
		c.syncServerSpace(ctx, srvGUID, srv.Name)
	}

	channels, err := c.mcp.ListChannels(ctx)
	if err != nil {
		log.Warn().Err(err).Msg("Failed to list exposed mssgs channels")
		return
	}

	// Prioritize currently viewed chat, then DMs, then community text channels.
	c.mu.RLock()
	viewed := c.viewingChannel
	c.mu.RUnlock()

	ordered := make([]mcpclient.Channel, 0, len(channels))
	for _, ch := range channels {
		if ch.ChannelGUID == viewed && ch.Type != "voice" && ch.Type != "watch_party" {
			ordered = append(ordered, ch)
		}
	}
	for _, ch := range channels {
		if ch.ChannelGUID != viewed && ch.Type == "dm" {
			ordered = append(ordered, ch)
		}
	}
	for _, ch := range channels {
		if ch.ChannelGUID != viewed && ch.Type != "dm" && ch.Type != "voice" && ch.Type != "watch_party" {
			ordered = append(ordered, ch)
		}
	}

	seenServers := make(map[string]string)

	for _, ch := range ordered {
		c.mu.Lock()
		prevCh, existed := c.channels[ch.ChannelGUID]
		c.channels[ch.ChannelGUID] = ch
		prevReconciled := c.reconciledCMS[ch.ChannelGUID]
		prevRead := c.lastConfirmedRead[ch.ChannelGUID]
		c.mu.Unlock()

		c.ensureSubscribed(ctx, ch)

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
			if latestCMS > c.reconciledCMS[ch.ChannelGUID] {
				c.reconciledCMS[ch.ChannelGUID] = latestCMS
			}
			if latestCMS > c.observedCMS[ch.ChannelGUID] {
				c.observedCMS[ch.ChannelGUID] = latestCMS
			}
			if confirmedCMS > c.lastConfirmedRead[ch.ChannelGUID] {
				c.lastConfirmedRead[ch.ChannelGUID] = confirmedCMS
			}
			c.mu.Unlock()
			// read_channel marks a DM as read, so an unread one waits for its next catch-up.
			if stampErr == nil && confirmedCMS >= latestCMS {
				c.checkDisappeared(ctx, ch.ChannelGUID)
			}
			c.syncPinnedMessages(ctx, ch.ChannelGUID)
			continue
		}

		// Live inbox diff: emit targeted ChatInfoChange when mute, block, or channel name changed.
		var changedInfo *bridgev2.ChatInfo
		if diff.changedMuteChannels[ch.ChannelGUID] {
			if changedInfo == nil {
				changedInfo = &bridgev2.ChatInfo{}
			}
			changedInfo.UserLocal = &bridgev2.UserLocalPortalInfo{MutedUntil: c.computeMuteState(ch)}
		}
		if ch.Type == "dm" {
			c.mu.RLock()
			partner := c.dmPartnerByCh[ch.ChannelGUID]
			isBlocked := c.blockedUsers[partner]
			c.mu.RUnlock()
			if partner != "" && diff.changedBlockedUsers[partner] {
				if changedInfo == nil {
					changedInfo = &bridgev2.ChatInfo{}
				}
				changedInfo.UserBlocked = ptr.Ptr(isBlocked)
			}
		} else if prevCh.Name != ch.Name || prevCh.ServerName != ch.ServerName {
			if changedInfo == nil {
				changedInfo = &bridgev2.ChatInfo{}
			}
			name := c.formatChannelDisplayName(ch)
			changedInfo.Name = ptr.Ptr(name)
		}
		if changedInfo != nil {
			c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.ChatInfoChange{
				EventMeta: simplevent.EventMeta{
					Type:         bridgev2.RemoteEventChatInfoChange,
					PortalKey:    c.makePortalKey(ch.ChannelGUID),
					OnlyExisting: true,
					Timestamp:    time.Now(),
				},
				ChatInfoChange: &bridgev2.ChatInfoChange{
					ChatInfo: changedInfo,
				},
			})
		}

		// Reconcile against reconciledCMS (NOT observedCMS) so an out-of-order SSE event or outbound send
		// never masks missed messages during catch-up.
		if latestCMS > prevReconciled {
			c.catchUpChannel(ctx, ch.ChannelGUID, prevReconciled)
		}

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

		c.syncPinnedMessages(ctx, ch.ChannelGUID)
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
		reqID := r.EffectiveID()
		if reqID == "" {
			continue
		}
		active[reqID] = r
		c.mu.RLock()
		_, existed := c.dmRequests[reqID]
		c.mu.RUnlock()
		if !existed {
			portalID := PortalPrefixDMRequest + reqID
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
						meta.DMRequestID = reqID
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
				ID: networkid.MessageID("dmreq-intro-" + reqID),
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
	for reqID, req := range active {
		c.dmRequests[reqID] = req
	}
	c.mu.Unlock()
}

func (c *MssgsClient) catchUpChannel(ctx context.Context, channelGUID string, afterCMS int64) {
	// Fetch up to 200 messages so bursts > 50 are never missed during catch-up.
	resp, err := c.mcp.ReadChannel(ctx, channelGUID, 200)
	if err != nil {
		c.UserLogin.Log.Warn().Err(err).Str("channel_guid", channelGUID).Msg("Failed to catch up mssgs channel")
		return
	}
	if resp.Stale {
		c.UserLogin.Log.Warn().
			Str("channel_guid", channelGUID).
			Int64("newest_cms", resp.NewestCMS).
			Int64("channel_latest_cms", resp.ChannelLatestCMS).
			Msg("mssgs read_channel reported stale cache; will retry on next poll")
	}

	msgs := slices.Clone(resp.Messages)
	slices.SortStableFunc(msgs, func(a, b mcpclient.Message) int {
		return cmp.Compare(a.CMS, b.CMS)
	})

	// Overlap the window slightly (5s) and reconcile via RemoteEventMessageUpsert so late-arriving
	// edits or messages with equal timestamps are reconciled without creating duplicates.
	windowStart := afterCMS - 5000
	if windowStart < 0 {
		windowStart = 0
	}
	maxServedCMS := afterCMS
	for _, msg := range msgs {
		if msg.CMS > maxServedCMS {
			maxServedCMS = msg.CMS
		}
		if msg.CMS <= windowStart {
			continue
		}
		c.enqueueIncomingMessage(msg, true)
		c.enqueueMessageReactions(msg)
	}
	c.removeDisappeared(channelGUID, c.bridgedDisappearing(ctx, channelGUID), msgs)

	// Only advance reconciledCMS when the read was non-stale.
	if !resp.Stale && maxServedCMS > afterCMS {
		c.mu.Lock()
		if maxServedCMS > c.reconciledCMS[channelGUID] {
			c.reconciledCMS[channelGUID] = maxServedCMS
		}
		c.mu.Unlock()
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

func (c *MssgsClient) formatChannelDisplayName(ch mcpclient.Channel) string {
	name := ch.Name
	if name != "" && !strings.HasPrefix(name, "#") {
		name = "#" + name
	}
	if ch.ServerName != "" && ch.ServerName != "Direct Messages" && (c.Main.Config.WantServerInChannelName() || !c.Main.Config.WantServerSpaces()) {
		name = fmt.Sprintf("%s (%s)", name, ch.ServerName)
	}
	return name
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

	name := c.formatChannelDisplayName(ch)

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

		c.mu.Lock()
		c.channelActivity[msg.ChannelGUID] = time.Now()
		c.mu.Unlock()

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
			c.enqueueMessageReactions(msg)
			c.enqueueIncomingEdit(msg)
		default:
			c.enqueueIncomingMessage(msg, false)
			c.enqueueMessageReactions(msg)
		}

	case "notifications/mssgs/reaction", "notifications/mssgs/bot_event":
		var reactEvt struct {
			ChannelGUID string `json:"channel_guid"`
			MessageID   string `json:"message_id"`
			UserGUID    string `json:"user_guid"`
			AuthorGUID  string `json:"author_guid"`
			Emoji       string `json:"emoji"`
			Action      string `json:"action"`
			Type        string `json:"type"`
			Removed     bool   `json:"removed"`
		}
		if err := json.Unmarshal(params, &reactEvt); err != nil {
			return
		}
		uid := firstNonEmpty(reactEvt.UserGUID, reactEvt.AuthorGUID)
		if reactEvt.ChannelGUID == "" || reactEvt.MessageID == "" || reactEvt.Emoji == "" || uid == "" {
			return
		}
		action := strings.ToLower(firstNonEmpty(reactEvt.Action, reactEvt.Type))
		if method == "notifications/mssgs/bot_event" && !strings.Contains(action, "react") {
			return
		}
		emoji := variationselector.FullyQualify(reactEvt.Emoji)
		evtType := bridgev2.RemoteEventReaction
		if reactEvt.Removed || strings.Contains(action, "remove") || strings.Contains(action, "delete") {
			evtType = bridgev2.RemoteEventReactionRemove
		}
		c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.Reaction{
			EventMeta: simplevent.EventMeta{
				Type:         evtType,
				PortalKey:    c.makePortalKey(reactEvt.ChannelGUID),
				Sender:       c.makeEventSender(uid),
				OnlyExisting: true,
				Timestamp:    time.Now(),
			},
			TargetMessage: networkid.MessageID(reactEvt.MessageID),
			EmojiID:       networkid.EmojiID(emoji),
			Emoji:         emoji,
		})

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
		uid := firstNonEmpty(typ.UserGUID, typ.AuthorGUID)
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

type inflightSend struct {
	channelGUID    string
	content        string
	hasAttachments bool
	startedAt      time.Time
	matchedCh      chan mcpclient.Message
}

type recentEdit struct {
	contentHash string
	at          time.Time
}

func isHexGUID(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')) {
			return false
		}
	}
	return true
}

// isNonCanonicalSendID reports whether an ID returned by mssgs send_message is a
// transport/temp identifier rather than the canonical event ID emitted by read_channel
// and ws:message_create (e.g. mssgs v17 returns a 64-char hex guid from SEND_MESSAGE
// while read_channel/SSE use l01ZZ... / evtZZ... message IDs).
func isNonCanonicalSendID(s string) bool {
	return s == "" || isHexGUID(s) || strings.HasPrefix(s, "local-api-")
}

func sentCMSKey(channelGUID string, cms int64) string {
	return fmt.Sprintf("%s:%d", channelGUID, cms)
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

func (c *MssgsClient) markRecentlySentCMS(channelGUID string, cms int64) {
	if channelGUID == "" || cms <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	c.recentlySentCMS[sentCMSKey(channelGUID, cms)] = now
	for k, ts := range c.recentlySentCMS {
		if now.Sub(ts) > 2*time.Minute {
			delete(c.recentlySentCMS, k)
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

func (c *MssgsClient) isRecentlySentCMS(channelGUID string, cms int64) bool {
	if channelGUID == "" || cms <= 0 {
		return false
	}
	c.mu.RLock()
	ts, ok := c.recentlySentCMS[sentCMSKey(channelGUID, cms)]
	c.mu.RUnlock()
	return ok && time.Since(ts) < 2*time.Minute
}

func (c *MssgsClient) registerInflightSend(w *inflightSend) {
	c.mu.Lock()
	c.inflightSends[w.channelGUID] = append(c.inflightSends[w.channelGUID], w)
	c.mu.Unlock()
}

func (c *MssgsClient) unregisterInflightSend(w *inflightSend) {
	c.mu.Lock()
	defer c.mu.Unlock()
	list := c.inflightSends[w.channelGUID]
	out := list[:0]
	for _, item := range list {
		if item != w {
			out = append(out, item)
		}
	}
	if len(out) == 0 {
		delete(c.inflightSends, w.channelGUID)
	} else {
		c.inflightSends[w.channelGUID] = out
	}
}

// matchInflightSend checks whether an incoming self-authored SSE create event corresponds
// to an outbound HandleMatrixMessage call currently in flight for the same channel.
// When it carries a canonical message ID, the message is forwarded to the waiter so
// HandleMatrixMessage persists the canonical ID in bridgev2's database.
func (c *MssgsClient) matchInflightSend(msg mcpclient.Message) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	list := c.inflightSends[msg.ChannelGUID]
	if len(list) == 0 {
		return false
	}
	now := time.Now()
	for _, w := range list {
		if now.Sub(w.startedAt) > 30*time.Second {
			continue
		}
		contentMatch := w.content == msg.Content
		if !contentMatch && w.hasAttachments && w.content == "" && strings.TrimSpace(msg.Content) == "" {
			contentMatch = true
		}
		if !contentMatch {
			continue
		}
		if msg.CMS > 0 {
			c.recentlySentCMS[sentCMSKey(msg.ChannelGUID, msg.CMS)] = now
		}
		if id := msg.EffectiveID(); id != "" {
			c.recentlySent[id] = now
			if !isNonCanonicalSendID(id) {
				select {
				case w.matchedCh <- msg:
				default:
				}
			}
		}
		return true
	}
	return false
}

func (c *MssgsClient) markRecentlyEdited(msgID, contentHash string) {
	if msgID == "" || contentHash == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	c.recentlyEdited[msgID] = recentEdit{contentHash: contentHash, at: now}
	for id, rec := range c.recentlyEdited {
		if now.Sub(rec.at) > 2*time.Minute {
			delete(c.recentlyEdited, id)
		}
	}
}

func (c *MssgsClient) isRecentlyEditedWithHash(msgID, contentHash string) bool {
	if msgID == "" || contentHash == "" {
		return false
	}
	c.mu.RLock()
	rec, ok := c.recentlyEdited[msgID]
	c.mu.RUnlock()
	return ok && rec.contentHash == contentHash && time.Since(rec.at) < 2*time.Minute
}

func (c *MssgsClient) recordSeenMessage(channelGUID, msgID string, cms int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	chSeen := c.seenMsgIDs[channelGUID]
	if chSeen == nil {
		chSeen = make(map[string]int64)
		c.seenMsgIDs[channelGUID] = chSeen
	}
	_, already := chSeen[msgID]
	chSeen[msgID] = cms
	if len(chSeen) > maxSeenMsgIDsPerChan {
		// Trim oldest entries by CMS to bound memory.
		var minCMS int64 = math.MaxInt64
		var minID string
		for id, ts := range chSeen {
			if ts < minCMS {
				minCMS = ts
				minID = id
			}
		}
		if minID != "" {
			delete(chSeen, minID)
		}
	}
	return already
}

func (c *MssgsClient) enqueueMessageReactions(msg mcpclient.Message) {
	if len(msg.Reactions) == 0 || msg.EffectiveID() == "" || msg.ChannelGUID == "" {
		return
	}
	for _, r := range msg.Reactions {
		if r.Emoji == "" {
			continue
		}
		emoji := variationselector.FullyQualify(r.Emoji)
		for _, uid := range r.EffectiveUsers() {
			if uid == "" {
				continue
			}
			c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.Reaction{
				EventMeta: simplevent.EventMeta{
					Type:         bridgev2.RemoteEventReaction,
					PortalKey:    c.makePortalKey(msg.ChannelGUID),
					Sender:       c.makeEventSender(uid),
					OnlyExisting: true,
					Timestamp:    time.Now(),
				},
				TargetMessage: networkid.MessageID(msg.EffectiveID()),
				EmojiID:       networkid.EmojiID(emoji),
				Emoji:         emoji,
			})
		}
	}
}

func (c *MssgsClient) enqueueIncomingMessage(msg mcpclient.Message, useUpsert bool) {
	msgID := msg.EffectiveID()
	if msgID == "" || msg.ChannelGUID == "" {
		return
	}

	c.mu.Lock()
	if msg.CMS > c.observedCMS[msg.ChannelGUID] {
		c.observedCMS[msg.ChannelGUID] = msg.CMS
	}
	if msg.AuthorGUID != "" && msg.AuthorGUID != string(c.GetUserID()) {
		if ch, ok := c.channels[msg.ChannelGUID]; ok && ch.Type == "dm" {
			c.dmPartnerByCh[msg.ChannelGUID] = msg.AuthorGUID
			c.dmChannelByPartner[msg.AuthorGUID] = msg.ChannelGUID
		}
	}
	c.mu.Unlock()

	selfGUID := string(c.GetUserID())
	isSelf := msg.AuthorGUID != "" && msg.AuthorGUID == selfGUID

	if c.isRecentlySent(msgID) {
		return
	}
	if isSelf && c.isRecentlySentCMS(msg.ChannelGUID, msg.CMS) {
		c.markRecentlySent(msgID)
		c.recordSeenMessage(msg.ChannelGUID, msgID, msg.CMS)
		return
	}
	if isSelf && c.matchInflightSend(msg) {
		c.recordSeenMessage(msg.ChannelGUID, msgID, msg.CMS)
		return
	}
	if !useUpsert && c.recordSeenMessage(msg.ChannelGUID, msgID, msg.CMS) {
		return
	}
	c.recordSeenMessage(msg.ChannelGUID, msgID, msg.CMS)

	ts := time.Now()
	if msg.CMS > 0 {
		ts = time.UnixMilli(msg.CMS)
	}

	evtType := bridgev2.RemoteEventMessage
	if useUpsert {
		evtType = bridgev2.RemoteEventMessageUpsert
	}

	c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.Message[mcpclient.Message]{
		EventMeta: simplevent.EventMeta{
			Type:         evtType,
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
		HandleExistingFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, data mcpclient.Message) (bridgev2.UpsertResult, error) {
			if len(existing) == 0 || c.hidesDisappearing(data) {
				return bridgev2.UpsertResult{}, nil
			}
			newHash := computeMessageFingerprint(data)
			if meta, ok := existing[0].Metadata.(*MessageMetadata); ok && meta != nil && (meta.ContentHash == "" || meta.ContentHash == newHash) {
				return bridgev2.UpsertResult{}, nil
			}
			return bridgev2.UpsertResult{
				SubEvents: []bridgev2.RemoteEvent{
					&simplevent.Message[mcpclient.Message]{
						EventMeta: simplevent.EventMeta{
							Type:         bridgev2.RemoteEventEdit,
							PortalKey:    portal.PortalKey,
							Sender:       c.makeEventSender(data.AuthorGUID),
							OnlyExisting: true,
							Timestamp:    time.Now(),
						},
						TargetMessage: networkid.MessageID(data.EffectiveID()),
						Data:          data,
						ConvertEditFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, d mcpclient.Message) (*bridgev2.ConvertedEdit, error) {
							return c.buildMultipartEdit(ctx, portal, intent, existing, d)
						},
					},
				},
			}, nil
		},
		ConvertEditFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, data mcpclient.Message) (*bridgev2.ConvertedEdit, error) {
			return c.buildMultipartEdit(ctx, portal, intent, existing, data)
		},
	})
}

func (c *MssgsClient) buildMultipartEdit(
	ctx context.Context,
	portal *bridgev2.Portal,
	intent bridgev2.MatrixAPI,
	existing []*database.Message,
	data mcpclient.Message,
) (*bridgev2.ConvertedEdit, error) {
	// A hidden disappearing message has nothing to update, and an own one sent from Matrix must keep its text.
	if len(existing) == 0 || c.hidesDisappearing(data) {
		return nil, bridgev2.ErrIgnoringRemoteEvent
	}
	// Ignore server-side message_update events that did not change user-visible content
	// (e.g. URL link-preview embed unfurls, reaction counts, or pin toggles) so Beeper
	// does not stamp "Edited" on untouched messages.
	newHash := computeMessageFingerprint(data)
	if c.isRecentlyEditedWithHash(data.EffectiveID(), newHash) {
		return nil, bridgev2.ErrIgnoringRemoteEvent
	}
	if meta, ok := existing[0].Metadata.(*MessageMetadata); ok && meta != nil && meta.ContentHash != "" && meta.ContentHash == newHash {
		return nil, bridgev2.ErrIgnoringRemoteEvent
	}

	converted, err := c.convertMssgsMessage(ctx, portal, intent, data)
	if err != nil {
		return nil, err
	}
	if converted == nil || len(converted.Parts) == 0 {
		return nil, bridgev2.ErrIgnoringRemoteEvent
	}

	existingByPart := make(map[networkid.PartID]*database.Message, len(existing))
	for _, e := range existing {
		existingByPart[e.PartID] = e
	}

	edit := &bridgev2.ConvertedEdit{}
	matchedParts := make(map[networkid.PartID]bool, len(converted.Parts))
	var added []*bridgev2.ConvertedMessagePart

	for _, part := range converted.Parts {
		if target, ok := existingByPart[part.ID]; ok {
			matchedParts[part.ID] = true
			edit.ModifiedParts = append(edit.ModifiedParts, part.ToEditPart(target))
		} else {
			added = append(added, part)
		}
	}

	// If single-part message had an older empty PartID, fall back to updating existing[0].
	if len(edit.ModifiedParts) == 0 && len(converted.Parts) == 1 && len(existing) == 1 {
		matchedParts[existing[0].PartID] = true
		edit.ModifiedParts = append(edit.ModifiedParts, converted.Parts[0].ToEditPart(existing[0]))
		added = nil
	}

	for _, e := range existing {
		if !matchedParts[e.PartID] {
			edit.DeletedParts = append(edit.DeletedParts, e)
		}
	}
	if len(added) > 0 {
		edit.AddedParts = &bridgev2.ConvertedMessage{Parts: added}
	}
	return edit, nil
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
			return c.buildMultipartEdit(ctx, portal, intent, existing, data)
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
		members := bridgev2.ChatMemberMap{}
		members.Set(bridgev2.ChatMember{
			EventSender: c.makeEventSender(string(c.GetUserID())),
			Membership:  event.MembershipJoin,
		})
		return &bridgev2.ChatInfo{
			Name: ptr.Ptr(name),
			Type: ptr.Ptr(database.RoomTypeSpace),
			Members: &bridgev2.ChatMemberList{
				IsFull:    false,
				MemberMap: members,
			},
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
	if cp, ok := c.profileCache[userGUID]; ok && time.Since(cp.fetchedAt) < profileCacheTTL {
		c.mu.RUnlock()
		return cp.profile, nil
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
	c.profileCache[userGUID] = cachedProfile{profile: p, fetchedAt: time.Now()}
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

func (c *MssgsClient) isManageableServer(serverGUID string) bool {
	if serverGUID == "" {
		return false
	}
	c.mu.RLock()
	_, ok := c.servers[serverGUID]
	c.mu.RUnlock()
	return ok
}

func (c *MssgsClient) GetCapabilities(_ context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	maxFileSize := c.currentUploadLimit()

	isDM := portal != nil && portal.RoomType == database.RoomTypeDM
	isSpace := portal != nil && (portal.RoomType == database.RoomTypeSpace || strings.HasPrefix(string(portal.ID), PortalPrefixServer))
	isDMReq := portal != nil && strings.HasPrefix(string(portal.ID), PortalPrefixDMRequest)

	if isSpace {
		serverGUID := strings.TrimPrefix(string(portal.ID), PortalPrefixServer)
		rf := &event.RoomFeatures{}
		if c.isManageableServer(serverGUID) {
			rf.State = event.StateFeatureMap{
				event.StateRoomName.Type:   {Level: event.CapLevelFullySupported},
				event.StateRoomAvatar.Type: {Level: event.CapLevelFullySupported},
			}
		}
		return rf
	}

	// Leave ID empty so RoomFeatures.GetID() derives a content hash whenever limits or flags change.
	rf := &event.RoomFeatures{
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
			event.CapMsgSticker: {
				MimeTypes: map[string]event.CapabilitySupportLevel{"image/*": event.CapLevelFullySupported},
				MaxSize:   maxFileSize,
			},
		},
		MaxTextLength:        4000,
		LocationMessage:      event.CapLevelPartialSupport,
		Reply:                event.CapLevelFullySupported,
		Edit:                 event.CapLevelFullySupported,
		Delete:               event.CapLevelFullySupported,
		Reaction:             event.CapLevelFullySupported,
		ReactionCount:        20,
		CustomEmojiReactions: true,
		ReadReceipts:         true,
		TypingNotifications:  true,
		BlockUser:            isDM && !isDMReq,
		DeleteChat:           isDMReq,
	}
	if isDMReq {
		rf.MessageRequest = &event.MessageRequestFeatures{
			AcceptWithButton: event.CapLevelFullySupported,
		}
	} else if !isDM && portal != nil {
		if meta, _ := portal.Metadata.(*PortalMetadata); meta != nil && c.isManageableServer(meta.ServerGUID) {
			rf.State = event.StateFeatureMap{
				event.StateRoomName.Type: {Level: event.CapLevelFullySupported},
			}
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

	isSticker := msg.Event != nil && msg.Event.Type == event.EventSticker

	switch {
	case isSticker || msg.Content.MsgType == event.MsgImage || msg.Content.MsgType == event.MsgVideo || msg.Content.MsgType == event.MsgAudio || msg.Content.MsgType == event.MsgFile:
		data, err := c.UserLogin.Bridge.Bot.DownloadMedia(ctx, msg.Content.URL, msg.Content.File)
		if err != nil {
			return nil, fmt.Errorf("failed to download Matrix media: %w", err)
		}
		limit := c.currentUploadLimit()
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
		if isSticker && !strings.Contains(fileName, ".") {
			fileName += ".png"
		}
		params.Attachments = []mcpclient.OutgoingAttachment{{
			Data: base64.StdEncoding.EncodeToString(data),
			Name: fileName,
			Type: mimeType,
		}}
		if !isSticker && msg.Content.FileName != "" && msg.Content.Body != "" && msg.Content.Body != msg.Content.FileName {
			params.Content = matrixContentToMarkdown(msg.Content)
		}

	case msg.Content.MsgType == event.MsgText || msg.Content.MsgType == event.MsgNotice || msg.Content.MsgType == event.MsgEmote:
		params.Content = matrixContentToMarkdown(msg.Content)

	case msg.Content.MsgType == event.MsgLocation:
		body := msg.Content.Body
		if msg.Content.GeoURI != "" {
			if body != "" {
				body += " (" + msg.Content.GeoURI + ")"
			} else {
				body = msg.Content.GeoURI
			}
		}
		params.Content = body

	default:
		return nil, fmt.Errorf("unsupported Matrix message type %q", msg.Content.MsgType)
	}

	inflight := &inflightSend{
		channelGUID:    channelGUID,
		content:        params.Content,
		hasAttachments: len(params.Attachments) > 0,
		startedAt:      time.Now(),
		matchedCh:      make(chan mcpclient.Message, 1),
	}
	c.registerInflightSend(inflight)
	defer c.unregisterInflightSend(inflight)

	resp, err := c.mcp.SendMessage(ctx, params)
	if err != nil {
		return nil, err
	}

	rawID := resp.MessageID
	cms := resp.CMS
	c.markRecentlySent(rawID)
	c.markRecentlySentCMS(channelGUID, cms)

	// mssgs send_message may return a 64-char hex guid (or local-api-* temp id) while
	// ws:message_create / read_channel / edit / delete / react use the canonical event ID
	// (e.g. l01ZZ...). Capture the canonical ID from the matching SSE event or read_channel
	// so bridgev2 stores the real ID and never duplicates the self-echo.
	var canonicalMsg *mcpclient.Message
	if isNonCanonicalSendID(rawID) {
		select {
		case m := <-inflight.matchedCh:
			canonicalMsg = &m
		case <-time.After(900 * time.Millisecond):
		case <-ctx.Done():
		}

		if canonicalMsg == nil {
			selfGUID := string(c.GetUserID())
			for attempt := 0; attempt < 2 && canonicalMsg == nil; attempt++ {
				if attempt > 0 {
					select {
					case m := <-inflight.matchedCh:
						canonicalMsg = &m
						continue
					case <-time.After(250 * time.Millisecond):
					case <-ctx.Done():
						break
					}
				}
				if rc, rerr := c.mcp.ReadChannel(ctx, channelGUID, 10); rerr == nil && rc != nil {
					for i := len(rc.Messages) - 1; i >= 0; i-- {
						cand := rc.Messages[i]
						if cand.AuthorGUID != selfGUID {
							continue
						}
						id := cand.EffectiveID()
						if isNonCanonicalSendID(id) {
							continue
						}
						if (cms > 0 && cand.CMS == cms) || (params.Content != "" && cand.Content == params.Content) {
							cCopy := cand
							canonicalMsg = &cCopy
							break
						}
					}
				}
			}
		}
	}

	msgID := rawID
	contentHash := ""
	if canonicalMsg != nil {
		msgID = canonicalMsg.EffectiveID()
		if canonicalMsg.CMS > 0 {
			cms = canonicalMsg.CMS
		}
		contentHash = computeMessageFingerprint(*canonicalMsg)
	} else if len(params.Attachments) == 0 {
		contentHash = computeMessageFingerprint(mcpclient.Message{Content: params.Content})
	}
	if msgID == "" {
		return nil, fmt.Errorf("mssgs send_message succeeded but returned no message_id")
	}
	if cms == 0 {
		cms = time.Now().UnixMilli()
	}

	c.markRecentlySent(rawID)
	c.markRecentlySent(msgID)
	c.markRecentlySentCMS(channelGUID, cms)
	if rawID != "" {
		c.recordSeenMessage(channelGUID, rawID, cms)
	}
	c.recordSeenMessage(channelGUID, msgID, cms)

	c.mu.Lock()
	c.channelActivity[channelGUID] = time.Now()
	if cms > c.observedCMS[channelGUID] {
		c.observedCMS[channelGUID] = cms
	}
	c.mu.Unlock()

	return &bridgev2.MatrixMessageResponse{
		DB: &database.Message{
			ID:        networkid.MessageID(msgID),
			SenderID:  c.GetUserID(),
			Timestamp: time.UnixMilli(cms),
			Metadata: &MessageMetadata{
				CMS:          cms,
				ContentHash:  contentHash,
				Disappearing: canonicalMsg != nil && canonicalMsg.OneView,
			},
		},
		StreamOrder: cms,
	}, nil
}

func (c *MssgsClient) HandleMatrixEdit(ctx context.Context, msg *bridgev2.MatrixEdit) error {
	if c.mcp == nil || !c.IsLoggedIn() {
		return fmt.Errorf("mssgs MCP server is not connected")
	}
	newText := matrixContentToMarkdown(msg.Content)
	newHash := computeMessageFingerprint(mcpclient.Message{Content: newText})
	c.markRecentlyEdited(string(msg.EditTarget.ID), newHash)
	if err := c.mcp.EditMessage(ctx, string(msg.Portal.ID), string(msg.EditTarget.ID), newText); err != nil {
		return err
	}
	if meta, ok := msg.EditTarget.Metadata.(*MessageMetadata); ok && meta != nil {
		meta.ContentHash = newHash
	}
	return nil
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

// --- ChatViewingNetworkAPI (enter_dm_chat / leave_dm_chat + adaptive subscription boost) ---

func (c *MssgsClient) HandleMatrixViewingChat(ctx context.Context, msg *bridgev2.MatrixViewingChat) error {
	if c.mcp == nil || !c.IsLoggedIn() || !c.Main.Config.WantSyncViewingChat() {
		return nil
	}
	var nextDM string
	var viewedCh mcpclient.Channel
	var hasViewedCh bool
	if msg.Portal != nil && !strings.HasPrefix(string(msg.Portal.ID), PortalPrefixDMRequest) && !strings.HasPrefix(string(msg.Portal.ID), PortalPrefixServer) {
		pid := string(msg.Portal.ID)
		c.mu.RLock()
		viewedCh, hasViewedCh = c.channels[pid]
		c.mu.RUnlock()
		if msg.Portal.RoomType == database.RoomTypeDM {
			nextDM = pid
		}
	}

	c.mu.Lock()
	prevDM := c.viewingChannel
	c.viewingChannel = nextDM
	if hasViewedCh {
		c.channelActivity[viewedCh.ChannelGUID] = time.Now()
	}
	c.mu.Unlock()

	if hasViewedCh {
		go c.ensureSubscribed(c.Main.br.BackgroundCtx, viewedCh)
	}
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

// --- MessageRequestAcceptingNetworkAPI & DeleteChatHandlingNetworkAPI (seamless ReIDPortal!) ---

func (c *MssgsClient) acceptDMRequestAndReID(ctx context.Context, reqID string) error {
	c.mu.RLock()
	req := c.dmRequests[reqID]
	c.mu.RUnlock()

	if err := c.mcp.AcceptDMRequest(ctx, reqID); err != nil {
		return err
	}

	c.mu.Lock()
	delete(c.dmRequests, reqID)
	c.mu.Unlock()

	// Synchronously look for the newly created DM channel (brief retry up to 3s) so we can ReIDPortal
	// in place and preserve the exact same Beeper room without breaking the first reply!
	sourceKey := c.makePortalKey(PortalPrefixDMRequest + reqID)
	var newChannel *mcpclient.Channel
pollLoop:
	for attempt := 0; attempt < 6; attempt++ {
		channels, err := c.mcp.ListChannels(ctx)
		if err == nil {
			for i := range channels {
				ch := channels[i]
				if ch.Type != "dm" {
					continue
				}
				if req.Username != "" && strings.EqualFold(ch.Name, req.Username) {
					newChannel = &ch
					break
				}
				if req.EffectiveUserGUID() != "" {
					if partner := c.resolveDMPartner(ctx, ch); partner == req.EffectiveUserGUID() {
						newChannel = &ch
						break
					}
				}
			}
		}
		if newChannel != nil {
			break
		}
		select {
		case <-ctx.Done():
			break pollLoop
		case <-time.After(500 * time.Millisecond):
		}
	}

	if newChannel != nil {
		targetKey := c.makePortalKey(newChannel.ChannelGUID)
		res, portal, err := c.UserLogin.Bridge.ReIDPortal(ctx, sourceKey, targetKey)
		if err != nil {
			c.UserLogin.Log.Warn().Err(err).Str("req_id", reqID).Str("channel_guid", newChannel.ChannelGUID).Msg("ReIDPortal failed after accepting DM request")
		} else if portal != nil {
			c.UserLogin.Log.Info().Int("reid_result", int(res)).Str("channel_guid", newChannel.ChannelGUID).Msg("Transitioned DM request portal to live DM")
			c.mu.Lock()
			c.channels[newChannel.ChannelGUID] = *newChannel
			if req.EffectiveUserGUID() != "" {
				c.dmPartnerByCh[newChannel.ChannelGUID] = req.EffectiveUserGUID()
				c.dmChannelByPartner[req.EffectiveUserGUID()] = newChannel.ChannelGUID
			}
			c.mu.Unlock()
			c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.ChatInfoChange{
				EventMeta: simplevent.EventMeta{
					Type:         bridgev2.RemoteEventChatInfoChange,
					PortalKey:    targetKey,
					OnlyExisting: true,
					Timestamp:    time.Now(),
				},
				ChatInfoChange: &bridgev2.ChatInfoChange{
					ChatInfo: &bridgev2.ChatInfo{
						MessageRequest: ptr.Ptr(false),
						ExtraUpdates: func(_ context.Context, p *bridgev2.Portal) bool {
							meta, _ := p.Metadata.(*PortalMetadata)
							if meta == nil {
								meta = &PortalMetadata{}
								p.Metadata = meta
							}
							meta.ChannelType = "dm"
							meta.DMRequestID = ""
							meta.ChannelName = newChannel.Name
							return true
						},
					},
				},
			})
			c.ensureSubscribed(ctx, *newChannel)
			return nil
		}
	}

	go c.syncAll(c.Main.br.BackgroundCtx, false)
	return nil
}

func (c *MssgsClient) HandleMatrixAcceptMessageRequest(ctx context.Context, msg *bridgev2.MatrixAcceptMessageRequest) error {
	if c.mcp == nil || !c.IsLoggedIn() {
		return fmt.Errorf("mssgs MCP server is not connected")
	}
	portalID := string(msg.Portal.ID)
	if !strings.HasPrefix(portalID, PortalPrefixDMRequest) {
		return nil
	}
	reqID := strings.TrimPrefix(portalID, PortalPrefixDMRequest)
	return c.acceptDMRequestAndReID(ctx, reqID)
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
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil, fmt.Errorf("mssgs MCP server is not connected")
	}
	q := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(query), "@"))

	// Search cached friend & DM partner index first before fetching remote profiles.
	type candidate struct {
		guid string
		name string
	}
	seen := make(map[string]bool)
	var matches []candidate
	c.mu.RLock()
	for uid, f := range c.friendsByGUID {
		if q == "" || strings.Contains(strings.ToLower(f.Username), q) || strings.Contains(strings.ToLower(f.DisplayName), q) || strings.Contains(strings.ToLower(uid), q) {
			seen[uid] = true
			matches = append(matches, candidate{guid: uid, name: firstNonEmpty(f.DisplayName, f.Username)})
		}
	}
	for chGUID, pGUID := range c.dmPartnerByCh {
		if seen[pGUID] {
			continue
		}
		name := c.channels[chGUID].Name
		if q == "" || strings.Contains(strings.ToLower(name), q) || strings.Contains(strings.ToLower(pGUID), q) {
			seen[pGUID] = true
			matches = append(matches, candidate{guid: pGUID, name: name})
		}
	}
	c.mu.RUnlock()

	out := make([]*bridgev2.ResolveIdentifierResponse, 0, len(matches))
	for _, m := range matches {
		out = append(out, c.buildContactResponse(ctx, m.guid, m.name, true))
	}
	return out, nil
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
		return nil, fmt.Errorf("no existing mssgs DM channel found with %q — start the DM once in mssgs desktop (with Access all DMs enabled) to bridge it", identifier)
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

// --- RoomNameHandlingNetworkAPI & RoomAvatarHandlingNetworkAPI ---

func (c *MssgsClient) HandleMatrixRoomName(ctx context.Context, msg *bridgev2.MatrixRoomName) (bool, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return false, fmt.Errorf("mssgs MCP server is not connected")
	}
	portalID := string(msg.Portal.ID)
	if strings.HasPrefix(portalID, PortalPrefixServer) {
		serverGUID := strings.TrimPrefix(portalID, PortalPrefixServer)
		if !c.isManageableServer(serverGUID) {
			return false, fmt.Errorf("you do not have permission to rename this mssgs server")
		}
		newName := strings.TrimSpace(msg.Content.Name)
		if newName == "" {
			return false, fmt.Errorf("server name cannot be empty")
		}
		if err := c.mcp.UpdateServer(ctx, serverGUID, newName); err != nil {
			return false, err
		}
		msg.Portal.Name = newName
		msg.Portal.NameSet = true
		return true, nil
	}

	meta, _ := msg.Portal.Metadata.(*PortalMetadata)
	if meta == nil || meta.ServerGUID == "" || meta.ChannelType == "dm" || meta.ChannelType == "dm_request" || !c.isManageableServer(meta.ServerGUID) {
		return false, fmt.Errorf("renaming is only supported on manageable mssgs server channels")
	}
	newName := strings.TrimSpace(msg.Content.Name)
	if meta.ServerName != "" {
		newName = strings.TrimSuffix(newName, " ("+meta.ServerName+")")
	}
	newName = strings.TrimSpace(strings.TrimPrefix(newName, "#"))
	if newName == "" {
		return false, fmt.Errorf("channel name cannot be empty")
	}
	if err := c.mcp.UpdateChannel(ctx, meta.ServerGUID, portalID, newName); err != nil {
		return false, err
	}
	meta.ChannelName = newName
	msg.Portal.Name = c.formatChannelDisplayName(mcpclient.Channel{
		Name:       newName,
		ServerName: meta.ServerName,
		Type:       meta.ChannelType,
	})
	msg.Portal.NameSet = true
	return true, nil
}

func (c *MssgsClient) HandleMatrixRoomAvatar(ctx context.Context, msg *bridgev2.MatrixRoomAvatar) (bool, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return false, fmt.Errorf("mssgs MCP server is not connected")
	}
	portalID := string(msg.Portal.ID)
	if !strings.HasPrefix(portalID, PortalPrefixServer) {
		return false, fmt.Errorf("avatar changes are only supported on manageable mssgs server spaces")
	}
	serverGUID := strings.TrimPrefix(portalID, PortalPrefixServer)
	if !c.isManageableServer(serverGUID) {
		return false, fmt.Errorf("you do not have permission to change this mssgs server icon")
	}
	if msg.Content.URL == "" {
		return false, fmt.Errorf("removing server icon is not supported")
	}
	data, err := c.UserLogin.Bridge.Bot.DownloadMedia(ctx, msg.Content.URL, nil)
	if err != nil {
		return false, fmt.Errorf("failed to download Matrix avatar: %w", err)
	}
	if err := c.mcp.SetServerIcon(ctx, serverGUID, base64.StdEncoding.EncodeToString(data)); err != nil {
		return false, err
	}
	msg.Portal.AvatarMXC = msg.Content.URL
	msg.Portal.AvatarSet = true
	return true, nil
}

// --- MediaResolvingNetworkAPI & ViewLimitedMediaHandlingNetworkAPI (hardened!) ---

func (c *MssgsClient) ResolveMedia(ctx context.Context, portal *bridgev2.Portal, msg *database.Message, _ jsontext.Value) (*bridgev2.ResolvedMedia, error) {
	if c.mcp == nil || !c.IsLoggedIn() {
		return nil, fmt.Errorf("mssgs MCP server is not connected")
	}
	if portal == nil || msg == nil {
		return nil, fmt.Errorf("missing portal or message")
	}
	// P0 hardening: always derive channel/message IDs from DB records and verify ownership + view-once flag.
	if msg.Room.Receiver != "" && msg.Room.Receiver != c.UserLogin.ID {
		return nil, fmt.Errorf("message does not belong to this login")
	}
	meta, _ := msg.Metadata.(*MessageMetadata)
	if meta == nil || !meta.IsOneView {
		return nil, fmt.Errorf("message is not a view-once attachment")
	}
	if meta.OneViewOpened {
		return nil, fmt.Errorf("view-once attachment has already been opened")
	}

	channelGUID := string(portal.ID)
	messageID := string(msg.ID)
	res, err := c.mcp.OpenOneViewAttachment(ctx, channelGUID, messageID)
	if err != nil {
		return nil, fmt.Errorf("failed to open mssgs view-once attachment: %w", err)
	}

	filePath := res.EffectivePath()
	linfo, err := os.Lstat(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to stat downloaded view-once file: %w", err)
	}
	if !linfo.Mode().IsRegular() {
		return nil, fmt.Errorf("refusing to read non-regular view-once file path")
	}
	if linfo.Size() > maxOneViewFileBytes {
		return nil, fmt.Errorf("view-once file exceeds maximum size (%d bytes)", maxOneViewFileBytes)
	}
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read downloaded view-once file: %w", err)
	}

	mimeType := firstNonEmpty(res.MimeType, res.Mimetype)
	if mimeType == "" || mimeType == "application/octet-stream" {
		mimeType = http.DetectContentType(data)
	}
	fileName := firstNonEmpty(res.FileName, res.Name, filepath.Base(filePath))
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
	// Only now: until it is uploaded, this file is the only copy left.
	c.removeOneViewFile(filePath)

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

	meta.OneViewOpened = true
	_ = c.UserLogin.Bridge.DB.Message.Update(ctx, msg)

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

// removeOneViewFile deletes the local copy that open_one_view_attachment wrote.
func (c *MssgsClient) removeOneViewFile(path string) {
	info, err := os.Lstat(path)
	if err == nil && info.Mode().IsRegular() {
		err = os.Remove(path)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		c.UserLogin.Log.Warn().Err(err).Msg("Failed to delete local view-once file")
	}
}

func (c *MssgsClient) HandleMatrixViewLimitedMedia(ctx context.Context, msg *bridgev2.MatrixViewLimitedMedia) error {
	if c.mcp == nil || !c.IsLoggedIn() || msg == nil || msg.Message == nil {
		return nil
	}
	meta, _ := msg.Message.Metadata.(*MessageMetadata)
	if meta == nil || !meta.IsOneView || meta.OneViewOpened {
		return nil
	}
	res, err := c.mcp.OpenOneViewAttachment(ctx, string(msg.Portal.ID), string(msg.Message.ID))
	if err != nil {
		return err
	}
	c.removeOneViewFile(res.EffectivePath())
	meta.OneViewOpened = true
	_ = c.UserLogin.Bridge.DB.Message.Update(ctx, msg.Message)
	return nil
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

	limit := c.Main.Config.BackfillLimit
	if limit <= 0 {
		limit = 50
	}
	if params.Count > 0 && params.Count < limit {
		limit = params.Count
	}
	if limit > 200 {
		limit = 200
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

	msgs := slices.Clone(resp.Messages)
	slices.SortStableFunc(msgs, func(a, b mcpclient.Message) int {
		return cmp.Compare(a.CMS, b.CMS)
	})

	var out []*bridgev2.BackfillMessage
	for _, msg := range msgs {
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
		var bfReactions []*bridgev2.BackfillReaction
		for _, r := range msg.Reactions {
			if r.Emoji == "" {
				continue
			}
			emoji := variationselector.FullyQualify(r.Emoji)
			for _, uid := range r.EffectiveUsers() {
				if uid == "" {
					continue
				}
				bfReactions = append(bfReactions, &bridgev2.BackfillReaction{
					Sender:  c.makeEventSender(uid),
					EmojiID: networkid.EmojiID(emoji),
					Emoji:   emoji,
				})
			}
		}
		out = append(out, &bridgev2.BackfillMessage{
			ConvertedMessage: converted,
			Sender:           sender,
			ID:               networkid.MessageID(msg.EffectiveID()),
			Timestamp:        ts,
			StreamOrder:      msg.CMS,
			Reactions:        bfReactions,
		})
		c.recordSeenMessage(portalID, msg.EffectiveID(), msg.CMS)
		c.mu.Lock()
		if msg.CMS > c.reconciledCMS[portalID] && !resp.Stale {
			c.reconciledCMS[portalID] = msg.CMS
		}
		if msg.CMS > c.observedCMS[portalID] {
			c.observedCMS[portalID] = msg.CMS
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
