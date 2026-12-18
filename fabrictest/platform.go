/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package fabrictest

// Platform selects which ledger platform a test network emulates.
// The zero value is not a valid platform.
type Platform int

const (
	// Fabric emulates a classic Hyperledger Fabric network.
	Fabric Platform = iota + 1
	// Chaguar emulates a Chaguar network.
	Chaguar
)

// String returns the platform's name: "fabric", "chaguar", or "unset" for the
// zero value.
func (p Platform) String() string {
	switch p {
	case Fabric:
		return "fabric"
	case Chaguar:
		return "chaguar"
	case 0:
		return "unset"
	default:
		return "unknown"
	}
}
