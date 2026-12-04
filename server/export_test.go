// SPDX-License-Identifier: MIT

package server

// SetReserveWaiting makes s call f each time a write starts to wait for a
// reservation that another write holds. It is set before s serves.
func SetReserveWaiting(s *Server, f func()) { s.reserved.waiting = f }
