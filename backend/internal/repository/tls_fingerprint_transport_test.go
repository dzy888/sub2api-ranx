//go:build unit

package repository

import (
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/stretchr/testify/require"
)

func TestProfileSupportsHTTP2(t *testing.T) {
	require.False(t, profileSupportsHTTP2(nil))
	require.False(t, profileSupportsHTTP2(&tlsfingerprint.Profile{Name: "node"}))
	require.False(t, profileSupportsHTTP2(&tlsfingerprint.Profile{ALPNProtocols: []string{"http/1.1"}}))
	require.True(t, profileSupportsHTTP2(tlsfingerprint.RustlsProfile()))
}
