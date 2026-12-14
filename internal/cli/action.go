package cli

import (
	"fmt"
	"strings"

	"github.com/monolithiclab/millstream/internal/stock"
)

// ActionCmd is "millstream action <name>", hidden: the action process of the stock action a step references as
// millstream/<name> (spec section 6.2). It speaks the action protocol on stdin and stdout; its logs go to stderr.
type ActionCmd struct {
	Name string `arg:"" help:"The stock action: http-fetch, sink-file or sink-webhook."`
}

// Run serves the protocol until shutdown.
func (c ActionCmd) Run(rt *Runtime) error {
	if _, ok := stock.Manifest(c.Name); !ok {
		return usageError(fmt.Sprintf("no stock action %q: want one of %s", c.Name, strings.Join(stock.Names(), ", ")))
	}
	if stock.Run(rt.Ctx, c.Name, rt.Version, rt.IO.In, rt.IO.Out, rt.IO.Err) != 0 {
		return errFailed
	}
	return nil
}
