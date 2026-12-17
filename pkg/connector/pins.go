package connector

import (
	"context"
	"slices"
	"strings"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// RegisterPinnedEventsHandler subscribes to Matrix m.room.pinned_events state changes so pinning or
// unpinning a message in a Matrix client or Beeper syncs directly to mssgs pin_message / unpin_message.
func RegisterPinnedEventsHandler(mx *matrix.Connector, br *bridgev2.Bridge) {
	if mx == nil || mx.EventProcessor == nil || br == nil {
		return
	}
	mx.EventProcessor.On(event.StatePinnedEvents, func(ctx context.Context, evt *event.Event) {
		if evt == nil || evt.RoomID == "" {
			return
		}
		// Ignore echo from the bridge bot itself.
		if br.Bot != nil && evt.Sender == br.Bot.GetMXID() {
			return
		}
		portal, err := br.GetPortalByMXID(ctx, evt.RoomID)
		if err != nil || portal == nil {
			return
		}
		portalID := string(portal.ID)
		if strings.HasPrefix(portalID, PortalPrefixServer) || strings.HasPrefix(portalID, PortalPrefixDMRequest) {
			return
		}
		user, err := br.GetExistingUserByMXID(ctx, evt.Sender)
		if err != nil || user == nil {
			return
		}
		login, _, err := portal.FindPreferredLogin(ctx, user, false)
		if err != nil || login == nil {
			return
		}
		cli, ok := login.Client.(*MssgsClient)
		if !ok || cli == nil || !cli.IsLoggedIn() || !cli.Main.Config.WantSyncPins() {
			return
		}
		if err := evt.Content.ParseRaw(evt.Type); err != nil {
			return
		}
		newPins := evt.Content.AsPinnedEvents().Pinned
		var prevPins []id.EventID
		if evt.Unsigned.PrevContent != nil {
			_ = evt.Unsigned.PrevContent.ParseRaw(evt.Type)
			prevPins = evt.Unsigned.PrevContent.AsPinnedEvents().Pinned
		} else {
			cli.mu.RLock()
			prevPins = slices.Clone(cli.pinnedEvents[portalID])
			cli.mu.RUnlock()
		}

		prevSet := make(map[id.EventID]bool, len(prevPins))
		for _, eid := range prevPins {
			prevSet[eid] = true
		}
		newSet := make(map[id.EventID]bool, len(newPins))
		for _, eid := range newPins {
			newSet[eid] = true
		}

		for _, eid := range newPins {
			if prevSet[eid] {
				continue
			}
			dbMsg, err := br.DB.Message.GetPartByMXID(ctx, eid)
			if err != nil || dbMsg == nil || dbMsg.Room != portal.PortalKey || dbMsg.ID == "" {
				continue
			}
			if err := cli.mcp.PinMessage(ctx, portalID, string(dbMsg.ID)); err != nil {
				cli.UserLogin.Log.Warn().Err(err).Str("channel_guid", portalID).Str("message_id", string(dbMsg.ID)).Msg("Failed to pin message on mssgs")
			}
		}
		for _, eid := range prevPins {
			if newSet[eid] {
				continue
			}
			dbMsg, err := br.DB.Message.GetPartByMXID(ctx, eid)
			if err != nil || dbMsg == nil || dbMsg.Room != portal.PortalKey || dbMsg.ID == "" {
				continue
			}
			if err := cli.mcp.UnpinMessage(ctx, portalID, string(dbMsg.ID)); err != nil {
				cli.UserLogin.Log.Warn().Err(err).Str("channel_guid", portalID).Str("message_id", string(dbMsg.ID)).Msg("Failed to unpin message on mssgs")
			}
		}

		cli.mu.Lock()
		cli.pinnedEvents[portalID] = slices.Clone(newPins)
		cli.mu.Unlock()
	})
}

// syncPinnedMessages fetches pinned messages from mssgs and updates m.room.pinned_events in Matrix
// when the set of bridged pinned event IDs changes, preserving any unrelated local Matrix pins.
func (c *MssgsClient) syncPinnedMessages(ctx context.Context, channelGUID string) {
	if c.mcp == nil || !c.IsLoggedIn() || !c.Main.Config.WantSyncPins() {
		return
	}
	portal, err := c.UserLogin.Bridge.GetExistingPortalByKey(ctx, c.makePortalKey(channelGUID))
	if err != nil || portal == nil || portal.MXID == "" {
		return
	}

	pinned, err := c.mcp.ListPinnedMessages(ctx, channelGUID)
	if err != nil {
		return
	}

	mxids := make([]id.EventID, 0, len(pinned))
	for _, msg := range pinned {
		msgID := msg.EffectiveID()
		if msgID == "" {
			continue
		}
		dbMsg, err := c.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, portal.PortalKey.Receiver, networkid.MessageID(msgID))
		if err != nil || dbMsg == nil || dbMsg.MXID == "" {
			continue
		}
		mxids = append(mxids, dbMsg.MXID)
	}

	c.mu.RLock()
	prev := c.pinnedEvents[channelGUID]
	c.mu.RUnlock()
	if slices.Equal(prev, mxids) {
		return
	}
	if len(prev) == 0 && len(mxids) == 0 {
		return
	}

	if _, err := c.UserLogin.Bridge.Bot.SendState(
		ctx,
		portal.MXID,
		event.StatePinnedEvents,
		"",
		&event.Content{
			Parsed: &event.PinnedEventsEventContent{Pinned: mxids},
		},
		time.Now(),
	); err != nil {
		c.UserLogin.Log.Debug().Err(err).Str("channel_guid", channelGUID).Msg("Failed to sync m.room.pinned_events")
		return
	}

	c.mu.Lock()
	c.pinnedEvents[channelGUID] = mxids
	c.mu.Unlock()
}

func (c *MssgsClient) resolveTargetMessageFromReplyOrArg(ctx context.Context, portal *bridgev2.Portal, replyToEventID id.EventID, arg string) string {
	if replyToEventID != "" {
		if dbMsg, err := c.UserLogin.Bridge.DB.Message.GetPartByMXID(ctx, replyToEventID); err == nil && dbMsg != nil && dbMsg.ID != "" {
			return string(dbMsg.ID)
		}
	}
	return arg
}
