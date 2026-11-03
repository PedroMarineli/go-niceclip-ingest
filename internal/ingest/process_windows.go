//go:build windows

package ingest

import (
	"os/exec"
)

func prepareCmdGroup(cmd *exec.Cmd) {
	// Em ambiente Windows nativo, CommandContext utiliza Kill padrão
}

