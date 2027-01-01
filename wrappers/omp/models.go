// SPDX-License-Identifier: MIT

package omp

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/sessionbus/peer-common/modelcatalog"
)

func (p *Wrapper) Models(ctx context.Context) ([]string, error) {
	cmd := modelcatalog.Command(ctx, p.native.RuntimePath, p.native.EntryPath, "models", "--json")
	output, err := modelcatalog.Output(cmd)
	if err != nil {
		return nil, err
	}
	var catalog struct {
		Models []struct {
			ID       string `json:"id"`
			Provider string `json:"provider"`
		} `json:"models"`
	}
	if json.Unmarshal(output, &catalog) != nil || catalog.Models == nil {
		return nil, errors.New("invalid OMP model catalog")
	}
	models := make([]string, 0, len(catalog.Models))
	for _, model := range catalog.Models {
		if model.Provider == "" || model.ID == "" {
			return nil, errors.New("invalid OMP model selector")
		}
		models = append(models, model.Provider+"/"+model.ID)
	}
	return models, nil
}
