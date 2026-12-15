// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package experimentalmetricmetadata

import "go.opentelemetry.io/collector/pdata/pcommon"

// SetResourceBody carries an optional, explicitly profiled resource snapshot.
func (s EntityStateDetails) SetResourceBody(body pcommon.Map, profile string) {
	body.CopyTo(s.orig.Body().SetEmptyMap())
	s.orig.Attributes().PutStr("suse.entity.body.profile", profile)
}
