package koordinator

import (
	"context" // Context
	"errors"  // New
	"time"
	"vektordeposu/kumepb"

	"vektordeposu/vektor" // Sonuc
)

// Yerlesim, kayıtların hangi düğümlerde saklanacağına karar veren ve kayıtları
// o düğümlerden geri toplayan katmandır. İstemci sunucusu (sunucu.go) yalnızca
// bu arayüzü kullanmaktadır; kume.conf'taki YERLESIM değeriyle seçilmektedir:
//
//	YERLESIM=basit   BasitYerlesim (basit_yerlesim.go): hazır, geçici
//	YERLESIM=shard   ShardYerlesim (aşağıda): ★ sizin yazacağınız
type Yerlesim interface {
	// Ekle, kaydı R düğüme yazmaktadır. nil döndüyse kayıt R düğümde fsync ile
	// yazılmış ve katalog da diske fsync ile yazılmıştır ("OK bir sözdür").
	// Hatalar: ErrVar, ErrYetersizKopya.
	Ekle(ctx context.Context, id uint64, metin string, v []byte) error

	// Getir, kaydın metnini kopyaların bulunduğu düğümlerden okumaktadır.
	// Hatalar: ErrBulunamadi (katalogda yok), ErrErisilemez (bütün kopyalar ölü).
	Getir(ctx context.Context, id uint64) (string, error)

	// Sor, soru vektörüne en yakın k kaydı bulmaktadır. cevapVeren/sorgulanan,
	// istemciye "RESULTS n 4/5" biçiminde bildirilmektedir.
	Sor(ctx context.Context, v []byte, k int) (sonuclar []vektor.Sonuc, cevapVeren, sorgulanan int, err error)

	// Toplam, katalogdaki kayıt sayısıdır (STATS çıktısının TOPLAM satırı).
	Toplam() int
}

var (
	ErrVar           = errors.New("VAR")
	ErrYetersizKopya = errors.New("YETERSIZ_KOPYA")
	ErrBulunamadi    = errors.New("NOT_FOUND")
	ErrErisilemez    = errors.New("ERISILEMEZ")
	ErrYapilmadi     = errors.New("henüz yazılmadı")
)

// ★★★ BURADAN SONRASI SİZİN YAZACAĞINIZ KISIMDIR (Görev B: shard koordinasyonu) ★★★
//
// ShardYerlesim, kayıtları shard'lara bölmekte ve her shard'ı R düğümde
// saklamaktadır. Ayrıntılar ödev dokümanının "Görev B" bölümündedir. Özet:
//
//   - Shard haritası: hangi shard hangi düğümlerde? Shard sayısını, id → shard
//     eşlemesini ve yeni katılan düğümlerin nasıl kullanılacağını kurgulayınız.
//     Yük dengesi ölçütü: 10.000 ADD sonrasında her düğümdeki kayıt sayısı
//     ortalamanın ±%20'si içinde olmalıdır.
//   - Ekle: id katalogda varsa ErrVar. Aynı id için eşzamanlı iki Ekle'den yalnızca
//     biri başarılı olmalıdır. R düğüme Kaydet isteklerini PARALEL gönderiniz
//     (zaman aşımı 3 sn); başarısız olanların yerine başka canlı düğüm deneyiniz.
//     R onay toplanamazsa ErrYetersizKopya. R onay geldiyse katalog.log'a ekleyiniz
//     → fsync → nil.
//   - Katalog: katalog.log yalnızca sona ekleme ile yazılmaktadır, biçimi sizin
//     tasarımınızdır. Koordinatör kill -9 ile öldürülüp yeniden başlatıldığında
//     katalog diskten yüklenmelidir. Katalogda olmayan bir id, bir düğümde bulunsa
//     bile hiçbir cevapta görünmemelidir.
//   - Getir: kopyaları sırayla deneyiniz (canlılar önce, her biri 1 sn zaman aşımı).
//     Hiçbiri cevap vermezse ErrErisilemez.
//   - Sor: bütün canlı düğümlere PARALEL sorunuz (zaman aşımı 2 sn), sonuçları
//     birleştiriniz, aynı id'yi bir kez sayınız, katalogda olmayanları atınız,
//     en iyi k taneyi döndürünüz (vektor.EnIyiK hazırdır).
//
// Düğümlerin listesi ve onlara gRPC istemcisi kume.go'dadır:
// kume.CanliUyeler(), kume.Uye(id), kume.Istemci(id).

type ShardYerlesim struct {
	kume    *Kume
	kopya   int
	katalog dagitimKatalogu
}

// Ayir atomiktir. Bul ve Toplam yalnızca onaylanmış kayıtları görür.
// Kalıcı sürümde Onayla, katalog.log eşitlendikten sonra başarı döndürür.
type dagitimKatalogu interface {
	Ayir(uint64) error
	Onayla(uint64, []uint32) error
	Iptal(uint64)
	Bul(uint64) ([]uint32, bool)
	Toplam() int
}

func YeniShardYerlesim(kume *Kume, kopya int, veri string) (*ShardYerlesim, error) {
	if kopya < 1 {
		return nil, ErrYetersizKopya
	}
	kat, err := dagitimKataloguAc(veri)
	if err != nil {
		return nil, err
	}
	return &ShardYerlesim{kume: kume, kopya: kopya, katalog: kat}, nil
}

// Ekle her düğümü en fazla bir kez dener. Ağ çağrıları sırasında kilit tutulmaz.
func (y *ShardYerlesim) Ekle(ctx context.Context, id uint64, metin string, v []byte) error {
	if err := y.katalog.Ayir(id); err != nil {
		return err
	}
	tamam := false
	defer func() {
		if !tamam {
			y.katalog.Iptal(id)
		}
	}()
	aday := dugumSirasi(id, y.kume.CanliUyeler())
	if len(aday) < y.kopya {
		return ErrYetersizKopya
	}
	type yanit struct {
		dugum    uint32
		basarili bool
	}
	kanal := make(chan yanit, len(aday))
	kopyalar := make([]uint32, 0, y.kopya)
	siradaki, beklenen := 0, 0
	for len(kopyalar) < y.kopya {
		for len(kopyalar)+beklenen < y.kopya && siradaki < len(aday) && ctx.Err() == nil {
			dugum := aday[siradaki].ID
			siradaki++
			beklenen++
			go func() {
				deneme, iptal := context.WithTimeout(ctx, 3*time.Second)
				defer iptal()
				c, err := y.kume.Istemci(dugum)
				if err == nil {
					_, err = c.Kaydet(deneme, &kumepb.KaydetIstek{Id: id, Metin: metin, Vektor: v})
				}
				kanal <- yanit{dugum, err == nil}
			}()
		}
		if beklenen == 0 {
			return ErrYetersizKopya
		}
		cevap := <-kanal
		beklenen--
		if cevap.basarili {
			kopyalar = append(kopyalar, cevap.dugum)
		}
	}
	if err := y.katalog.Onayla(id, kopyalar); err != nil {
		return err
	}
	tamam = true
	return nil
}

func (y *ShardYerlesim) Getir(ctx context.Context, id uint64) (string, error) {
	ids, ok := y.katalog.Bul(id)
	if !ok {
		return "", ErrBulunamadi
	}
	var canli, diger []uint32
	for _, no := range ids {
		if u, varMi := y.kume.Uye(no); varMi && u.Canli {
			canli = append(canli, no)
		} else {
			diger = append(diger, no)
		}
	}
	for _, no := range append(canli, diger...) {
		if ctx.Err() != nil {
			break
		}
		c, err := y.kume.Istemci(no)
		if err != nil {
			continue
		}
		deneme, iptal := context.WithTimeout(ctx, time.Second)
		cevap, err := c.Getir(deneme, &kumepb.GetirIstek{Id: id})
		iptal()
		if err == nil && cevap.Bulundu {
			return cevap.Metin, nil
		}
	}
	return "", ErrErisilemez
}

// Sor bütün düğümler için aynı süre sınırını kullanır.
func (y *ShardYerlesim) Sor(ctx context.Context, v []byte, k int) ([]vektor.Sonuc, int, int, error) {
	if k < 1 || k > 100 {
		return nil, 0, 0, ErrGecersiz
	}
	sorgu, iptal := context.WithTimeout(ctx, 2*time.Second)
	defer iptal()
	uyeler := y.kume.CanliUyeler()
	kanal := make(chan *kumepb.AraCevap, len(uyeler))
	for _, u := range uyeler {
		go func() {
			c, err := y.kume.Istemci(u.ID)
			if err != nil {
				kanal <- nil
				return
			}
			// Yarım kalmış kayıtlar ilk k sonucu doldurabilir.
			a, err := c.Ara(sorgu, &kumepb.AraIstek{Vektor: v, K: 100})
			if err != nil {
				kanal <- nil
				return
			}
			kanal <- a
		}()
	}
	sayi := 0
	tekil := make(map[uint64]vektor.Sonuc)
	for range uyeler {
		a := <-kanal
		if a == nil {
			continue
		}
		sayi++
		for _, s := range a.Sonuclar {
			if _, ok := y.katalog.Bul(s.Id); !ok {
				continue
			}
			if eski, ok := tekil[s.Id]; !ok || s.Skor > eski.Skor {
				tekil[s.Id] = vektor.Sonuc{ID: s.Id, Skor: s.Skor, Metin: s.Metin}
			}
		}
	}
	sonuclar := make([]vektor.Sonuc, 0, len(tekil))
	for _, s := range tekil {
		sonuclar = append(sonuclar, s)
	}
	return vektor.EnIyiK(sonuclar, k), sayi, len(uyeler), nil
}
func (y *ShardYerlesim) Toplam() int { return y.katalog.Toplam() }
