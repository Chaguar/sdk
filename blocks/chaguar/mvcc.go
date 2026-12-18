/*
Copyright IBM Corp. All Rights Reserved.

SPDX-License-Identifier: Apache-2.0
*/

package chaguar

import (
	sdk "github.com/Chaguar/sdk"
	"github.com/Chaguar/sdk/blocks"
)

func NewMVCCValidator(db blocks.RecordGetter, log sdk.Logger) *blocks.MVCCValidator {
	v := blocks.NewMVCCValidator(db, true, log)
	v.Codes = CodesByStatus()
	return v
}
