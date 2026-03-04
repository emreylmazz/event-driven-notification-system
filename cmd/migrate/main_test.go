package main

import (
	"os/exec"
	"testing"
)

func TestMigrate_InvalidDirection_ExitsNonZero(t *testing.T) {
	// Run the migrate command as a subprocess so os.Exit can be asserted.
	cmd := exec.Command("go", "run", ".", "-direction=invalid")

	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected non-zero exit, got success. output=%s", string(out))
	}

	// Optional: output contains "unknown direction"
	if len(out) == 0 {
		t.Fatalf("expected some output")
	}
}
