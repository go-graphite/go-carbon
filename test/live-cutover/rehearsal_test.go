package livecutover

import (
	"os"
	"os/exec"
	"testing"
)

func TestLiveCutover(t *testing.T) {
	root := os.Getenv("CARBON_LIVE_CUTOVER_DIR")
	if root == "" {
		t.Skip("set CARBON_LIVE_CUTOVER_DIR to run the live cutover rehearsal")
	}

	cmd := exec.CommandContext(t.Context(), "python3", "-B", "rehearse.py", root)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
}
