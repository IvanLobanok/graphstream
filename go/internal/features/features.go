// Package features exports untransformed cumulative host features.
package features

import (
	"encoding/csv"
	"fmt"
	"io"
	"math/bits"
	"sort"
	"strconv"
	"strings"

	"github.com/IvanLobanok/graphstream/internal/event"
	"github.com/IvanLobanok/graphstream/internal/graph"
)

func Write(w io.Writer, g *graph.Graph, hosts *event.Names) error {
	c := csv.NewWriter(w)
	if err := c.Write(strings.Split("host,out_deg,in_deg,uniq_out,uniq_in,new_out,new_in,failed_ratio_out,bytes_out,bytes_in", ",")); err != nil {
		return err
	}
	ids := make([]uint32, 0, len(g.Nodes))
	for id := range g.Nodes {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return hosts.Name(ids[i]) < hosts.Name(ids[j]) })
	number := func(n uint64) string { return strconv.FormatUint(n, 10) }
	for _, id := range ids {
		n := g.Nodes[id]
		var ratio float64
		if n.Sent.Connections > 0 {
			ratio = float64(n.Sent.Failures) / float64(n.Sent.Connections)
		}
		out, in := strconv.Itoa(len(n.Out)), strconv.Itoa(len(n.In))
		sent, carryOut := bits.Add64(n.Sent.ForwardBytes, n.Received.BackwardBytes, 0)
		received, carryIn := bits.Add64(n.Sent.BackwardBytes, n.Received.ForwardBytes, 0)
		if carryIn != 0 || carryOut != 0 {
			return fmt.Errorf("combined byte count overflows for %s", hosts.Name(id))
		}
		row := []string{hosts.Name(id), number(n.Sent.Connections), number(n.Received.Connections),
			out, in, out, in, strconv.FormatFloat(ratio, 'g', -1, 64),
			number(sent), number(received)}
		if err := c.Write(row); err != nil {
			return err
		}
	}
	c.Flush()
	return c.Error()
}
