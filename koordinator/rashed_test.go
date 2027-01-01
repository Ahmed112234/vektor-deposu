package koordinator

import (
	"context"
	"slices"
	"testing"
)

func TestRashedDagitim(t *testing.T) {
	for id, want := range map[uint64]int{0: 0, 255: 255, 256: 0, 257: 1, 1000: 232} {
		if shardNo(id) != want {
			t.Fatal(id)
		}
	}
	if len(dugumSirasi(1, nil)) != 0 {
		t.Fatal("boş küme")
	}
	var uyeler []Uye
	for i := uint32(1); i <= 5; i++ {
		uyeler = append(uyeler, Uye{ID: i, Canli: true})
	}
	say := map[uint32]int{}
	for i := uint64(1); i <= 10000; i++ {
		a := dugumSirasi(i, uyeler)
		if len(a) != 5 {
			t.Fatal(i)
		}
		for j, u := range a {
			if u.ID != uyeler[(shardNo(i)+j)%5].ID {
				t.Fatal(i, j)
			}
		}
		say[a[0].ID]++
		say[a[1].ID]++
	}
	for _, u := range uyeler {
		if say[u.ID] < 3200 || say[u.ID] > 4800 {
			t.Fatal(say)
		}
	}
	t.Log(say)
}
func TestRashedHatalar(t *testing.T) {
	t.Setenv("GECICI_KATALOG", "1")
	y, err := YeniShardYerlesim(&Kume{}, 2, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if y.Ekle(context.Background(), 4, "test", nil) != ErrYetersizKopya {
			t.Fatal("rezervasyon")
		}
	}
	if _, err := y.Getir(context.Background(), 4); err != ErrBulunamadi {
		t.Fatal(err)
	}
	if y.Toplam() != 0 {
		t.Fatal("toplam")
	}
	if y.katalog.Ayir(4) != nil || y.katalog.Ayir(4) != ErrVar {
		t.Fatal("aynı kimlik")
	}
	if err := y.katalog.Onayla(4, []uint32{1, 3}); err != nil {
		t.Fatal(err)
	}
	ids, ok := y.katalog.Bul(4)
	if !ok || !slices.Equal(ids, []uint32{1, 3}) || y.Toplam() != 1 {
		t.Fatal(ids)
	}
	if _, err := y.Getir(context.Background(), 4); err != ErrErisilemez {
		t.Fatal(err)
	}
}
