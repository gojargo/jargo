package genesys

// Sample AudioHook messages, as Genesys sends them.

func sampleOpenMessage() map[string]any {
	return map[string]any{
		"version": "2",
		"type":    "open",
		"seq":     1,
		"id":      "test-session-123",
		"parameters": map[string]any{
			"conversationId": "conv-456",
			"participant": map[string]any{
				"ani":  "+1234567890",
				"dnis": "+0987654321",
			},
			"media": []any{
				map[string]any{
					"type":     "audio",
					"format":   "PCMU",
					"channels": []any{"external"},
					"rate":     8000,
				},
			},
		},
	}
}

func sampleOpenMessageWithInputVariables() map[string]any {
	return map[string]any{
		"version": "2",
		"type":    "open",
		"seq":     1,
		"id":      "test-session-123",
		"parameters": map[string]any{
			"conversationId": "conv-456",
			"participant": map[string]any{
				"ani":  "+1234567890",
				"dnis": "+0987654321",
			},
			"media": []any{
				map[string]any{
					"type":     "audio",
					"format":   "PCMU",
					"channels": []any{"external"},
					"rate":     8000,
				},
			},
			"inputVariables": map[string]any{
				"customer_id": "cust-789",
				"queue_name":  "billing",
				"priority":    "high",
				"language":    "es-ES",
			},
		},
	}
}

func samplePingMessage() map[string]any {
	return map[string]any{
		"version":  "2",
		"type":     "ping",
		"seq":      5,
		"id":       "test-session-123",
		"position": "PT10.5S",
	}
}

func sampleCloseMessage() map[string]any {
	return map[string]any{
		"version":  "2",
		"type":     "close",
		"seq":      10,
		"id":       "test-session-123",
		"position": "PT30.0S",
		"parameters": map[string]any{
			"reason": "disconnect",
		},
	}
}

// samplePausedMessage is Genesys saying it has paused the audio stream.
func samplePausedMessage() map[string]any {
	return map[string]any{
		"version":    "2",
		"type":       "paused",
		"seq":        7,
		"id":         "test-session-123",
		"position":   "PT15.0S",
		"parameters": map[string]any{},
	}
}

// sampleResumedMessage is Genesys saying it has resumed the audio stream.
func sampleResumedMessage() map[string]any {
	return map[string]any{
		"version":  "2",
		"type":     "resumed",
		"seq":      8,
		"id":       "test-session-123",
		"position": "PT15.0S",
		"parameters": map[string]any{
			"start":     "PT15.0S",
			"discarded": "PT4.2S",
		},
	}
}

func sampleUpdateMessage() map[string]any {
	return map[string]any{
		"version":  "2",
		"type":     "update",
		"seq":      8,
		"id":       "test-session-123",
		"position": "PT20.0S",
		"parameters": map[string]any{
			"participant": map[string]any{
				"ani":  "+1234567890",
				"dnis": "+0987654321",
				"name": "John Doe",
			},
		},
	}
}

func sampleErrorMessage() map[string]any {
	return map[string]any{
		"version": "2",
		"type":    "error",
		"seq":     9,
		"id":      "test-session-123",
		"parameters": map[string]any{
			"code":    500,
			"message": "Internal server error",
		},
	}
}

func sampleDTMFMessage(digit string) map[string]any {
	return map[string]any{
		"version":  "2",
		"type":     "dtmf",
		"seq":      6,
		"id":       "test-session-123",
		"position": "PT12.0S",
		"parameters": map[string]any{
			"digit": digit,
		},
	}
}
