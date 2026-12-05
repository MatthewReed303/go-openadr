// SPDX-License-Identifier: MIT

package server_test

import (
	"context"
	"time"

	"github.com/otfabric/go-openadr/server"
)

// counts is what Server.Stats returns.
type counts = server.ServerStats

// bounded sets the bounds of what a VTN waits for: Config.WriteWait,
// Config.StoreTimeout and Config.NotificationTimeout, zero for the
// default.
func bounded(cfg server.Config, writeWait, storeTimeout, notificationTimeout time.Duration) server.Config {
	cfg.WriteWait, cfg.StoreTimeout, cfg.NotificationTimeout = writeWait, storeTimeout, notificationTimeout
	return cfg
}

// shutdown is Server.Shutdown.
func shutdown(ctx context.Context, vtn *server.Server) error { return vtn.Shutdown(ctx) }

// statsOf is Server.Stats.
func statsOf(vtn *server.Server) counts { return vtn.Stats() }
