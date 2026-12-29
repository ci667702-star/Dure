package engine

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/ci667702-star/Dure/internal/core"
)

// Store는 원하는 상태를 보관한다.
type Store interface {
	Load() ([]core.Service, error)
	Save([]core.Service) error
}

// Memory는 저장하지 않는 Store다. 시험과 시연에 쓴다.
type Memory struct{}

func (Memory) Load() ([]core.Service, error) { return nil, nil }
func (Memory) Save([]core.Service) error     { return nil }

// File은 JSON 파일 하나에 저장한다.
type File string

type fileFormat struct {
	Format   int            `json:"format"`
	Services []core.Service `json:"services"`
}

func (f File) Load() ([]core.Service, error) {
	b, err := os.ReadFile(string(f))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var v fileFormat
	if err := json.Unmarshal(b, &v); err != nil {
		return nil, fmt.Errorf("상태 파일 %s이 깨져 있습니다: %w", string(f), err)
	}
	if v.Format != 1 {
		return nil, fmt.Errorf("상태 파일 %s: 지원하지 않는 형식 %d", string(f), v.Format)
	}
	for _, s := range v.Services {
		if _, ok := s.Revs[s.Target]; !ok {
			return nil, fmt.Errorf("상태 파일 %s: %s의 배포 정보가 없습니다", string(f), s.Name)
		}
	}
	return v.Services, nil
}

// Save는 임시 파일에 다 쓴 뒤 이름을 바꾼다. 쓰는 도중 전원이 꺼져도
// 예전 파일이나 새 파일 중 하나는 온전히 남는다.
func (f File) Save(list []core.Service) error {
	b, err := json.MarshalIndent(fileFormat{1, list}, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(string(f))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".state-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(b)
	if err == nil {
		err = tmp.Sync()
	}
	if cerr := tmp.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), string(f))
}
