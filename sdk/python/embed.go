// Package python holds the Python SDK, the single file millstream.py: millstream init action --lang python copies it
// into the action it writes.
package python

import _ "embed"

// FileName is the SDK's file name in an action's directory.
const FileName = "millstream.py"

// Source is the SDK.
//
//go:embed millstream.py
var Source []byte
