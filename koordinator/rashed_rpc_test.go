package koordinator

import (
	"context"
	"net"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"vektordeposu/kumepb"
)

// Gerçek gRPC bağlantısında bir düğümün hata veya gecikmesini üretir.
type sinamaDugumu struct {
	kumepb.UnimplementedDugumServer
	yaz, oku, ara string
}

func sinamaHatasi(ctx context.Context, durum string) error {
	switch durum {
	case "bekle":
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(6 * time.Second):
			return status.Error(codes.Internal, "süre sınırı yok")
		}
	case "hata":
		return status.Error(codes.Unavailable, "deneme")
	}
	return nil
}
func (d *sinamaDugumu) Kaydet(ctx context.Context, r *kumepb.KaydetIstek) (*kumepb.KaydetCevap, error) {
	return &kumepb.KaydetCevap{}, sinamaHatasi(ctx, d.yaz)
}
func (d *sinamaDugumu) Getir(ctx context.Context, r *kumepb.GetirIstek) (*kumepb.GetirCevap, error) {
	return &kumepb.GetirCevap{Bulundu: true, Metin: "deneme"}, sinamaHatasi(ctx, d.oku)
}
func (d *sinamaDugumu) Ara(ctx context.Context, r *kumepb.AraIstek) (*kumepb.AraCevap, error) {
	return &kumepb.AraCevap{Sonuclar: []*kumepb.Sonuc{
		{Id: 99, Skor: 1, Metin: "onaysız"}, {Id: 256, Skor: 0.9, Metin: "deneme"},
	}}, sinamaHatasi(ctx, d.ara)
}

func sinamaYerlesimi(t *testing.T, dugumler ...*sinamaDugumu) *ShardYerlesim {
	t.Helper()
	k := &Kume{uyeler: make(map[uint32]*uyeKaydi), baglanti: make(map[string]*grpc.ClientConn)}
	for i, d := range dugumler {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		s := grpc.NewServer()
		kumepb.RegisterDugumServer(s, d)
		go s.Serve(ln)
		t.Cleanup(s.Stop)
		id := uint32(i + 1)
		k.uyeler[id] = &uyeKaydi{Uye: Uye{ID: id, Canli: true, Adres: ln.Addr().String()}}
	}
	t.Cleanup(func() {
		for _, c := range k.baglanti {
			c.Close()
		}
	})
	t.Setenv("GECICI_KATALOG", "1")
	y, err := YeniShardYerlesim(k, 2, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return y
}

func TestRashedYedek(t *testing.T) {
	y := sinamaYerlesimi(t, &sinamaDugumu{yaz: "hata"}, &sinamaDugumu{}, &sinamaDugumu{})
	if err := y.Ekle(t.Context(), 256, "deneme", nil); err != nil {
		t.Fatal(err)
	}
	ids, ok := y.katalog.Bul(256)
	slices.Sort(ids)
	if !ok || !slices.Equal(ids, []uint32{2, 3}) || y.Toplam() != 1 {
		t.Fatalf("kopyalar: %v", ids)
	}
}

func TestRashedEksikOnay(t *testing.T) {
	y := sinamaYerlesimi(t, &sinamaDugumu{}, &sinamaDugumu{yaz: "hata"}, &sinamaDugumu{yaz: "hata"})
	for range 2 {
		if err := y.Ekle(t.Context(), 256, "deneme", nil); err != ErrYetersizKopya {
			t.Fatal(err)
		}
		if _, err := y.Getir(t.Context(), 256); err != ErrBulunamadi || y.Toplam() != 0 {
			t.Fatal("yarım kayıt görünür")
		}
	}
}

func sinamaSuresi(t *testing.T, basla time.Time, hedef time.Duration) {
	t.Helper()
	sure := time.Since(basla)
	t.Logf("beklenen %v, ölçülen %v", hedef, sure)
	if sure < hedef-150*time.Millisecond || sure > hedef+900*time.Millisecond {
		t.Errorf("beklenmeyen süre: %v", sure)
	}
}

func TestRashedKaydet3sn(t *testing.T) {
	y := sinamaYerlesimi(t, &sinamaDugumu{yaz: "bekle"}, &sinamaDugumu{yaz: "bekle"}, &sinamaDugumu{}, &sinamaDugumu{})
	basla := time.Now()
	if err := y.Ekle(t.Context(), 256, "deneme", nil); err != nil {
		t.Fatal(err)
	}
	sinamaSuresi(t, basla, 3*time.Second)
	ids, _ := y.katalog.Bul(256)
	slices.Sort(ids)
	if !slices.Equal(ids, []uint32{3, 4}) {
		t.Fatal(ids)
	}
}

func TestRashedGetir1sn(t *testing.T) {
	y := sinamaYerlesimi(t, &sinamaDugumu{oku: "bekle"}, &sinamaDugumu{})
	if err := y.katalog.Ayir(256); err != nil {
		t.Fatal(err)
	}
	if err := y.katalog.Onayla(256, []uint32{1, 2}); err != nil {
		t.Fatal(err)
	}
	basla := time.Now()
	metin, err := y.Getir(t.Context(), 256)
	sinamaSuresi(t, basla, time.Second)
	if err != nil || metin != "deneme" {
		t.Fatal(metin, err)
	}
}

func TestRashedSor2sn(t *testing.T) {
	y := sinamaYerlesimi(t, &sinamaDugumu{}, &sinamaDugumu{}, &sinamaDugumu{ara: "bekle"}, &sinamaDugumu{ara: "bekle"})
	if err := y.Ekle(t.Context(), 256, "deneme", nil); err != nil {
		t.Fatal(err)
	}
	basla := time.Now()
	s, n, m, err := y.Sor(t.Context(), nil, 10)
	sinamaSuresi(t, basla, 2*time.Second)
	if err != nil || n != 2 || m != 4 || len(s) != 1 || s[0].ID != 256 {
		t.Fatalf("sonuç=%v yanıt=%d/%d hata=%v", s, n, m, err)
	}
}
