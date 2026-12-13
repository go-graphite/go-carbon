package main

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/go-graphite/go-carbon/internal/inputlog/inventory"
	"github.com/go-graphite/go-carbon/internal/sealedinventory"
)

func inventoryMain(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: storectl inventory inputlog|sealed|parts|placement [flags]")
	}
	switch args[0] {
	case "inputlog":
		return inventory.Main(args[1:])
	case "sealed":
		return sealedinventory.Main(args[1:])
	case "parts":
		return inventoryParts(context.Background(), args[1:], os.Stdout)
	case "placement":
		return inventoryPlacement(context.Background(), args[1:], os.Stdout)
	default:
		return fmt.Errorf("unknown inventory action %q; use inputlog, sealed, parts or placement", args[0])
	}
}
