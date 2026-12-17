package main

import (
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/matrix/mxmain"

	"github.com/DeviaVir/mssgs-bridge/pkg/connector"
)

var (
	Tag       = ""
	Commit    = ""
	BuildTime = ""
)

func main() {
	m := mxmain.BridgeMain{
		Name:        "mssgs-bridge",
		Description: "A Matrix/Beeper puppeting bridge for mss.gs backed by the local mssgs desktop MCP server.",
		URL:         "https://github.com/DeviaVir/mssgs-bridge",
		Version:     "0.3.0",
		Connector:   connector.NewMssgsConnector(),
	}
	m.PostInit = func() {
		if proc, ok := m.Bridge.Commands.(*commands.Processor); ok {
			connector.RegisterCommands(proc)
		}
		connector.RegisterPinnedEventsHandler(m.Matrix, m.Bridge)
	}
	m.InitVersion(Tag, Commit, BuildTime)
	m.Run()
}
