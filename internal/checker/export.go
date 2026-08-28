package checker

import "github.com/anishathalye/porcupine"

// Model exposes the register model for visualization, which needs the same
// Describe functions the checker used.
func Model() porcupine.Model { return registerModel }
