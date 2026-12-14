package internal

import (
	"os"
	"testing"

	charm "charm.land/log/v2"
)

func TestMain(m *testing.M) {
	SetLogLevel(charm.DebugLevel)

	os.Exit(m.Run())
}
