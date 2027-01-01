package koordinator

import (
	"fmt"
	"log"
	"os"
	"slices"
	"sync"
)

// B2 bağlandığında bu dosyanın yerine kalıcı uyarlayıcı kullanılmalıdır.
type geciciKatalog struct {
	mu      sync.RWMutex
	ayrilan map[uint64]bool
	kayit   map[uint64][]uint32
}

func dagitimKataloguAc(veri string) (dagitimKatalogu, error) {
	if os.Getenv("GECICI_KATALOG") != "1" {
		return nil, fmt.Errorf("kalıcı katalog bağlı değil; yalnızca deneme için GECICI_KATALOG=1")
	}
	log.Print("UYARI: geçici katalog kullanılıyor; yeniden başlatmada kayıtlar kaybolur")
	return &geciciKatalog{ayrilan: make(map[uint64]bool), kayit: make(map[uint64][]uint32)}, nil
}
func (g *geciciKatalog) Ayir(id uint64) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.kayit[id]; ok || g.ayrilan[id] {
		return ErrVar
	}
	g.ayrilan[id] = true
	return nil
}
func (g *geciciKatalog) Onayla(id uint64, ids []uint32) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.ayrilan[id] {
		return ErrVar
	}
	g.kayit[id] = slices.Clone(ids)
	delete(g.ayrilan, id)
	return nil
}
func (g *geciciKatalog) Iptal(id uint64) { g.mu.Lock(); delete(g.ayrilan, id); g.mu.Unlock() }
func (g *geciciKatalog) Bul(id uint64) ([]uint32, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	ids, ok := g.kayit[id]
	return slices.Clone(ids), ok
}
func (g *geciciKatalog) Toplam() int { g.mu.RLock(); defer g.mu.RUnlock(); return len(g.kayit) }
