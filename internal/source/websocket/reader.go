package websocket

import transport "github.com/cucccumba/eventchaos/internal/transport/websocket"

// Keep the source error identity stable for existing consumers.
var ErrReadQueueFull = transport.ErrReadQueueFull
