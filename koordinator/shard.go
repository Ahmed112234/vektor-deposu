package koordinator

// shardSayisi, toplam mantıksal shard sayısıdır.
const shardSayisi = 256

// shardNo, kaydın hangi shard'a ait olduğunu belirler.
func shardNo(id uint64) int {
	return int(id % shardSayisi)
}

// dugumSirasi, kaydın yerleştirileceği canlı düğümleri
// öncelik sırasına göre döndürür.
func dugumSirasi(id uint64, canlilar []Uye) []Uye {
	dugumSayisi := len(canlilar)

	if dugumSayisi == 0 {
		return nil
	}

	baslangic := shardNo(id) % dugumSayisi

	siraliDugumler := make([]Uye, 0, dugumSayisi)

	for i := 0; i < dugumSayisi; i++ {
		indeks := (baslangic + i) % dugumSayisi

		siraliDugumler = append(siraliDugumler, canlilar[indeks])
	}

	return siraliDugumler
}
