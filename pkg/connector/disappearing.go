package connector

import (
	"context"
	"slices"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"

	"github.com/DeviaVir/mssgs-bridge/pkg/mcpclient"
)

const (
	disappearingNotice = "Disappearing message. Open it in mssgs."
	// A message this new may not have reached read_channel yet, so its absence means nothing.
	disappearedMinAge = time.Minute
)

// hidesDisappearing reports whether only a notice of this message may reach Matrix.
func (c *MssgsClient) hidesDisappearing(msg mcpclient.Message) bool {
	return msg.OneView && !c.Main.Config.WantDisappearingMessages()
}

// disappearingStandIn is what is bridged in place of a hidden disappearing message.
// View-once attachments stay: they carry no content until they are tapped.
func disappearingStandIn(msg mcpclient.Message) mcpclient.Message {
	standIn := mcpclient.Message{
		ID:          msg.ID,
		MessageID:   msg.MessageID,
		ChannelGUID: msg.ChannelGUID,
		ServerGUID:  msg.ServerGUID,
		AuthorGUID:  msg.AuthorGUID,
		ReplyTo:     msg.ReplyTo,
		CMS:         msg.CMS,
		OneView:     true,
	}
	for _, att := range msg.Attachments {
		if att.OnetimeView {
			standIn.Attachments = append(standIn.Attachments, att)
		}
	}
	if len(standIn.Attachments) == 0 {
		standIn.Content = disappearingNotice
	}
	return standIn
}

// findDisappeared returns the bridged disappearing messages that mssgs no longer has.
//
// read_channel serves a contiguous run of recent messages, and fewer than asked for, so a missing
// message is only known to be gone when it lies between the oldest and newest one served.
func findDisappeared(bridged []*database.Message, served []mcpclient.Message, now time.Time) []*database.Message {
	var oldest, newest int64
	servedIDs := make(map[networkid.MessageID]bool, len(served))
	for _, msg := range served {
		servedIDs[networkid.MessageID(msg.EffectiveID())] = true
		if msg.CMS <= 0 {
			continue
		}
		if oldest == 0 || msg.CMS < oldest {
			oldest = msg.CMS
		}
		newest = max(newest, msg.CMS)
	}
	var gone []*database.Message
	for _, msg := range bridged {
		meta, _ := msg.Metadata.(*MessageMetadata)
		if meta == nil || !meta.Disappearing || servedIDs[msg.ID] ||
			meta.CMS <= oldest || meta.CMS >= newest ||
			now.Sub(time.UnixMilli(meta.CMS)) < disappearedMinAge {
			continue
		}
		// One entry per message, not per part.
		if !slices.ContainsFunc(gone, func(g *database.Message) bool { return g.ID == msg.ID }) {
			gone = append(gone, msg)
		}
	}
	return gone
}

func (c *MssgsClient) bridgedDisappearing(ctx context.Context, channelGUID string) []*database.Message {
	recent, err := c.UserLogin.Bridge.DB.Message.GetLastNInPortal(ctx, c.makePortalKey(channelGUID), 200)
	if err != nil {
		c.UserLogin.Log.Warn().Err(err).Str("channel_guid", channelGUID).Msg("Failed to look up bridged disappearing messages")
		return nil
	}
	return slices.DeleteFunc(recent, func(msg *database.Message) bool {
		meta, _ := msg.Metadata.(*MessageMetadata)
		return meta == nil || !meta.Disappearing
	})
}

// removeDisappeared redacts disappearing messages whose delete was missed while the bridge or the desktop app was away.
func (c *MssgsClient) removeDisappeared(channelGUID string, bridged []*database.Message, served []mcpclient.Message) {
	for _, msg := range findDisappeared(bridged, served, time.Now()) {
		c.UserLogin.Bridge.QueueRemoteEvent(c.UserLogin, &simplevent.MessageRemove{
			EventMeta: simplevent.EventMeta{
				Type:         bridgev2.RemoteEventMessageRemove,
				PortalKey:    c.makePortalKey(channelGUID),
				Sender:       c.makeEventSender(string(msg.SenderID)),
				OnlyExisting: true,
				Timestamp:    time.Now(),
			},
			TargetMessage: msg.ID,
		})
	}
}

// checkDisappeared runs after a (re)connect, when nothing new may have arrived to trigger a catch-up.
func (c *MssgsClient) checkDisappeared(ctx context.Context, channelGUID string) {
	bridged := c.bridgedDisappearing(ctx, channelGUID)
	if len(bridged) == 0 {
		return
	}
	resp, err := c.mcp.ReadChannel(ctx, channelGUID, 200)
	if err != nil {
		c.UserLogin.Log.Warn().Err(err).Str("channel_guid", channelGUID).Msg("Failed to check for disappeared messages")
		return
	}
	c.removeDisappeared(channelGUID, bridged, resp.Messages)
}
