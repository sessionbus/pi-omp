// SPDX-License-Identifier: MIT

package pi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"

	"github.com/sessionbus/peer-common/modelcatalog"
)

func (p *Wrapper) Models(ctx context.Context) ([]string, error) {
	cmd := modelcatalog.Command(ctx, p.executable, "--mode", "rpc", "--no-session")
	cmd.Stdin = strings.NewReader("{\"type\":\"get_available_models\",\"id\":\"model-catalog\"}\n")
	output, err := modelcatalog.Output(cmd)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(output))
	for {
		var reply struct {
			Type, ID, Command string
			Success           bool
			Data              struct {
				Models []struct {
					ID, Provider string
				}
			}
		}
		if err := decoder.Decode(&reply); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, errors.New("Pi model catalog missing")
			}
			return nil, errors.New("invalid Pi model catalog reply")
		}
		if reply.Type != "response" || reply.ID != "model-catalog" {
			continue
		}
		if !reply.Success || reply.Command != "get_available_models" || reply.Data.Models == nil {
			return nil, errors.New("invalid Pi model catalog")
		}
		models := make([]string, 0, len(reply.Data.Models))
		for _, model := range reply.Data.Models {
			if model.Provider == "" || model.ID == "" {
				return nil, errors.New("invalid Pi model selector")
			}
			models = append(models, model.Provider+"/"+model.ID)
		}
		return models, nil
	}
}
