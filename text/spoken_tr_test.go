package text_test

import (
	"testing"

	"github.com/gojargo/jargo/language"
)

// Turkish: what each transform should say, for a native speaker to review.

// turkishCases is what each transform should say in Turkish.
//
//nolint:gochecknoglobals // test table
var turkishCases = []transformCases{
	{"ExpandNumbers", []spokenCase{
		{language.Turkish, "1 bin kişi", "1 bin kişi"},
		{language.Turkish, "1 bin 500 kişi", "1 bin beş yüz kişi"},
		{language.Turkish, "2 bin kişi", "iki bin kişi"},
		{language.Turkish, "1 milyon kişi", "bir milyon kişi"},
		{language.Turkish, "2026'dakiler", "iki bin yirmi altıdakiler"},
		{language.Turkish, "2026'dakinden", "iki bin yirmi altıdakinden"},
		{language.Turkish, "2026'nınkinden", "iki bin yirmi altınınkinden"},
		{language.Turkish, "Bakiye 2.500", "Bakiye iki bin beş yüz"},
		{language.Turkish, "12,05", "on iki virgül sıfır beş"},
		{language.Turkish, "1.250.000 kişi", "bir milyon iki yüz elli bin kişi"},
		{language.Turkish, "1000 kişi", "bin kişi"},
		{language.Turkish, "-5 derece", "eksi beş derece"},
		{language.Turkish, "2026'daki", "iki bin yirmi altıdaki"},
		{language.Turkish, "4'e bölün", "dörde bölün"},
		{language.Turkish, "2'si, 3'ü", "ikisi, üçü"},
		{language.Turkish, "2. gün, 2026. yıl", "2. gün, 2026. yıl"},
		{language.Turkish, "10'luk", "onluk"},
		{language.Turkish, "100'lük", "yüzlük"},
		{language.Turkish, "Sürüm 1.2.3", "Sürüm 1.2.3"},
		{language.Turkish, "2-3 gün içinde", "iki ila üç gün içinde"},
		{language.Turkish, "10 - 15 kişi", "on ila on beş kişi"},
		{language.Turkish, "Sayfa 2-3", "Sayfa iki-üç"},
	}},
	{"ExpandNumbers(WithDigitCutoff(2025))", []spokenCase{
		{language.Turkish, "Kod 2030", "Kod 2 0 3 0"},
		{language.Turkish, "2026'da", "2 0 2 6'da"},
	}},
	{"ExpandPercentages", []spokenCase{
		{language.Turkish, "%1000 artış", "yüzde bin artış"},
		{language.Turkish, "%12.5 faiz", "%12.5 faiz"},
		{language.Turkish, "%2.5-3.5 arası", "%2.5 ile %3.5 arası"},
		{language.Turkish, "2.5-3.5% faiz", "2.5 ila 3.5% faiz"},
		{language.Turkish, "%5-%10 indirim", "yüzde beş ila on indirim"},
		{language.Turkish, "İndirim %5-10. Sonra", "İndirim yüzde beş ila on. Sonra"},
		{language.Turkish, "Yıllık -%5 düşüş", "Yıllık eksi yüzde beş düşüş"},
		{language.Turkish, "-%5-10 arası", "eksi yüzde beş ile on arası"},
		{language.Turkish, "-%12.5 faiz", "-%12.5 faiz"},
		{language.Turkish, "%50'yken", "yüzde elliyken"},
		{language.Turkish, "%18 KDV", "yüzde on sekiz KDV"},
		{language.Turkish, "%50 indirim var.", "yüzde elli indirim var."},
		{language.Turkish, "%20'si", "yüzde yirmisi"},
		{language.Turkish, "%37,5'lik", "yüzde otuz yedi virgül beşlik"},
		{language.Turkish, "%3,25'ten", "yüzde üç virgül iki beşten"},
		{language.Turkish, "12,5%'lik", "yüzde on iki virgül beşlik"},
		{language.Turkish, "%5-10 indirim", "yüzde beş ila on indirim"},
		{language.Turkish, "% 12,5'lik", "yüzde on iki virgül beşlik"},
		{language.Turkish, "5-10% indirim", "yüzde beş ila on indirim"},
	}},
	{"ExpandPercentages(true)", []spokenCase{
		{language.Turkish, "%1,10", "yüzde bir virgül bir sıfır"},
	}},
	{"ExpandCurrency", []spokenCase{
		{language.Turkish, "2.50-3.50 TL", "2.50 ila üç Türk lirası elli kuruş"},
		{language.Turkish, "100 TL'yken", "yüz Türk lirasıyken"},
		{language.Turkish, "50 TL'dekiler", "elli Türk lirasındakiler"},
		{language.Turkish, "Bakiye 2.500 TL.", "Bakiye iki bin beş yüz Türk lirası."},
		{language.Turkish, "Toplam 1.250,75 TL", "Toplam bin iki yüz elli Türk lirası yetmiş beş kuruş"},
		{language.Turkish, "Fiyat 12,50 €.", "Fiyat on iki avro elli sent."},
		{language.Turkish, "25TL, $25 ve 25$", "yirmi beş Türk lirası, yirmi beş dolar ve yirmi beş dolar"},
		{language.Turkish, "₺5 ve £10", "beş Türk lirası ve on sterlin"},
		{language.Turkish, "$2,5 milyon", "iki virgül beş milyon dolar"},
		{language.Turkish, "25 TL'den", "yirmi beş Türk lirasından"},
		{language.Turkish, "25 TL'ye", "yirmi beş Türk lirasına"},
		{language.Turkish, "25 TL'm", "yirmi beş Türk liram"},
		{language.Turkish, "250 TL'niz", "iki yüz elli Türk liranız"},
		{language.Turkish, "25 TL'si", "yirmi beş Türk lirası"},
		{language.Turkish, "25 TL'sinden", "yirmi beş Türk lirasından"},
		{language.Turkish, "25 TL'yle", "yirmi beş Türk lirasıyla"},
		{language.Turkish, "25 TL'ydi", "yirmi beş Türk lirasıydı"},
		{language.Turkish, "25 TL'DEN", "yirmi beş Türk lirasından"},
		{language.Turkish, "25,50 TL'ye", "yirmi beş Türk lirası elli kuruşa"},
		{language.Turkish, "25,50 TL'nin", "yirmi beş Türk lirası elli kuruşun"},
		{language.Turkish, "25,50 TL'si", "yirmi beş Türk lirası elli kuruşu"},
		{language.Turkish, "5 €'u", "beş avroyu"},
		{language.Turkish, "100 TL 3 taksit", "yüz Türk lirası 3 taksit"},
		{language.Turkish, "25,50 TL'm", "yirmi beş Türk lirası elli kuruşum"},
		{language.Turkish, "600 TL'dir", "altı yüz Türk lirasıdır"},
		{language.Turkish, "100 TL'lik", "yüz Türk liralık"},
		{language.Turkish, "5 TLX", "5 TLX"},
		{language.Turkish, "2,5 milyon TL", "iki virgül beş milyon Türk lirası"},
		{language.Turkish, "1 234,50 TL", "bin iki yüz otuz dört Türk lirası elli kuruş"},
		{language.Turkish, "Fiyat 2.50 TL", "Fiyat iki Türk lirası elli kuruş"},
		{language.Turkish, "Fiyat 1.250 TL", "Fiyat bin iki yüz elli Türk lirası"},
		// The currency's name after the amount isn't said twice.
		{language.Turkish, "Fiyat $20 dolar", "Fiyat yirmi dolar"},
		{language.Turkish, "Fiyat ₺500 lira", "Fiyat ₺500 lira"},
		{language.Turkish, "Fiyat $20 dolara", "Fiyat $20 dolara"},
		// Three digits after the decimal separator may be thousands.
		{language.Turkish, "Fiyat 1,500 TL", "Fiyat 1,500 TL"},
		{language.Turkish, "Fiyat $1,500", "Fiyat $1,500"},
		{language.Turkish, "Fiyat 0,125 TL", "Fiyat sıfır Türk lirası on iki kuruş"},
		{language.Turkish, "$1,234 milyon", "bir virgül iki üç dört milyon dolar"},
		{language.Turkish, "1 bin TL", "bin Türk lirası"},
		{language.Turkish, "10-15 TL", "on ila on beş Türk lirası"},
	}},
	{"ExpandUnits", []spokenCase{
		{language.Turkish, "5 km yürüyün.", "beş kilometre yürüyün."},
		{language.Turkish, "5kg", "beş kilogram"},
		{language.Turkish, "5 kg'lık", "beş kilogramlık"},
		{language.Turkish, "3 GB'lık", "üç gigabaytlık"},
		{language.Turkish, "10-15 km", "on ila on beş kilometre"},
		{language.Turkish, "5 km/h", "beş kilometre saat"},
		{language.Turkish, "5 m/s", "beş metre saniye"},
		{language.Turkish, "25 °C", "yirmi beş derece Santigrat"},
		{language.Turkish, "2,5 km", "iki virgül beş kilometre"},
		{language.Turkish, "5 dk ve 30 sn", "beş dakika ve otuz saniye"},
		// "m" is minutes in a duration.
		{language.Turkish, "1h 30m", "bir saat otuz dakika"},
		{language.Turkish, "1h 30m'de", "bir saat otuz dakikada"},
		{language.Turkish, "5m 30s", "beş dakika otuz saniye"},
		{language.Turkish, "5m 30sn", "beş dakika otuz saniye"},
		{language.Turkish, "1sa 30m", "bir saat otuz dakika"},
		{language.Turkish, "1h 5m/sn", "1h beş metre saniye"},
		{language.Turkish, "5 km/sa", "beş kilometre saat"},
		{language.Turkish, "75 kW'tan", "yetmiş beş kilovattan"},
		{language.Turkish, "10 kWh'ten", "on kilovat saatten"},
		{language.Turkish, "120 m²", "yüz yirmi metrekare"},
		{language.Turkish, "5V", "beş volt"},
		{language.Turkish, "5 V", "beş volt"},
		{language.Turkish, "5G ağ, 5M kişi", "5G ağ, 5M kişi"},
		{language.Turkish, "3 GB'ye", "üç gigabayta"},
		{language.Turkish, "3 GB'nin", "üç gigabaytın"},
		{language.Turkish, "5 km'le", "beş kilometreyle"},
	}},
	{"EmailToSpeech", []spokenCase{
		{language.Turkish, "ali@firma.com", "ali et firma nokta kom"},
		{language.Turkish, "ali@firma.com.tr", "ali et firma nokta kom nokta te re"},
		{language.Turkish, "a_b-c+d@x.com", "a alt çizgi b tire c artı d et x nokta kom"},
	}},
	{"NormalizeDates", []spokenCase{
		{language.Turkish, "Son ödeme tarihi 05.03.2026", "Son ödeme tarihi beş Mart iki bin yirmi altı"},
		{language.Turkish, "Son ödeme 05.03.2026", "Son ödeme 05.03.2026"},
		{language.Turkish, "Teslim 15.07.2026 tarihinde", "Teslim on beş Temmuz iki bin yirmi altı tarihinde"},
		{language.Turkish, "15.07.2026 TARİHİNDE", "on beş Temmuz iki bin yirmi altı TARİHİNDE"},
		{language.Turkish, "05.03.2026'da", "beş Mart iki bin yirmi altıda"},
		{language.Turkish, "tarih 03/04/2026", "tarih üç Nisan iki bin yirmi altı"},
		{language.Turkish, "tarih 2026-12-31'de", "tarih otuz bir Aralık iki bin yirmi altıda"},
		{language.Turkish, "31.02.2026", "31.02.2026"},
	}},
	{"NormalizeTimes", []spokenCase{
		{language.Turkish, "saat 14:30", "saat on dört otuz"},
		{language.Turkish, "14.30'da", "on dört otuzda"},
		{language.Turkish, "Saat 14.30", "Saat on dört otuz"},
		{language.Turkish, "Oran 3.45 oldu", "Oran 3.45 oldu"},
		{language.Turkish, "13:00-17:00", "on üç ila on yedi"},
		{language.Turkish, "13:00-17:00 arası açık", "on üç ile on yedi arası açık"},
		{language.Turkish, "saat 09:05", "saat dokuz sıfır beş"},
		{language.Turkish, "Saat 9:00 ile 17:00 arası", "Saat dokuz ile on yedi arası"},
		// Without a cue it may not be a time.
		{language.Turkish, "Yuhanna 3:16'yı oku", "Yuhanna 3:16'yı oku"},
		{language.Turkish, "Oran 16:10", "Oran 16:10"},
		{language.Turkish, "Fiyat 3.45-4.20 arası", "Fiyat 3.45-4.20 arası"},
		{language.Turkish, "14.30 saatinde gelin", "on dört otuz saatinde gelin"},
		{language.Turkish, "Video 1:30 dakika", "Video 1:30 dakika"},
		{language.Turkish, "09:05'te", "dokuz sıfır beşte"},
		{language.Turkish, "14.00'te", "on dörtte"},
		{language.Turkish, "25:00", "25:00"},
	}},
	{"ExpandOrdinals", []spokenCase{
		{language.Turkish, "Lütfen 3. taksiti ödeyin.", "Lütfen üçüncü taksiti ödeyin."},
		{language.Turkish, "12. katında", "on ikinci katında"},
		{language.Turkish, "4. kat", "dördüncü kat"},
		{language.Turkish, "50. madde", "ellinci madde"},
		{language.Turkish, "XXI. yüzyılın", "yirmi birinci yüzyılın"},
		{language.Turkish, "Sıra 2. Peki?", "Sıra 2. Peki?"},
		{language.Turkish, "2. gün", "ikinci gün"},
		{language.Turkish, "3. haftasında", "üçüncü haftasında"},
		// A capitalized noun may start the next sentence.
		{language.Turkish, "3. Taksit ödenmedi", "üçüncü Taksit ödenmedi"},
		{language.Turkish, "Taksit sayısı 3. Taksit tutarı", "Taksit sayısı 3. Taksit tutarı"},
		{language.Turkish, "2026. yıl", "2026. yıl"},
		{language.Turkish, "245. sokak", "iki yüz kırk beşinci sokak"},
	}},
	{"ExpandAbbreviations", []spokenCase{
		{language.Turkish, "KDV'den", "katma değer vergisinden"},
		{language.Turkish, "KDV'si", "katma değer vergisi"},
		{language.Turkish, "KDV'siz", "katma değer vergisiz"},
		{language.Turkish, "KDV'li", "katma değer vergili"},
		{language.Turkish, "IBAN'ınız", "ibanınız"},
		{language.Turkish, "Dr. Yılmaz", "doktor Yılmaz"},
		{language.Turkish, "TBMM'de", "te be me mede"},
		{language.Turkish, "KDVSIZ", "KDVSIZ"},
	}},
	{"VoiceFormatter", []spokenCase{
		{language.Turkish, "**%50** indirim, 5 km", "yüzde elli indirim, beş kilometre"},
	}},
	{"VoiceFormatter(all)", []spokenCase{
		{
			language.Turkish,
			"Toplam 1.250,75 TL, %18 KDV dahil.",
			"Toplam bin iki yüz elli Türk lirası yetmiş beş kuruş, yüzde on sekiz katma değer vergisi dahil.",
		},
		{
			language.Turkish,
			"Son ödeme tarihi 05.03.2026, saat 14:30.",
			"Son ödeme tarihi beş Mart iki bin yirmi altı, saat on dört otuz.",
		},
	}},
}

// turkishEveryday is sentences a bot commonly says: as written, by default, and
// with every option on.
//
//nolint:gochecknoglobals // test table
var turkishEveryday = []everydaySentence{
	{
		"Toplam tutar 1.250,75 TL.",
		"Toplam tutar bin iki yüz elli Türk lirası yetmiş beş kuruş.",
		"Toplam tutar bin iki yüz elli Türk lirası yetmiş beş kuruş.",
	},
	{"Fiyat 1,500 TL.", "Fiyat 1,500 TL.", "Fiyat 1,500 TL."},
	{
		"Hesabınızda 250 TL'niz var.",
		"Hesabınızda iki yüz elli Türk liranız var.",
		"Hesabınızda iki yüz elli Türk liranız var.",
	},
	{
		"Bunun 25 TL'si kargo ücreti.",
		"Bunun yirmi beş Türk lirası kargo ücreti.",
		"Bunun yirmi beş Türk lirası kargo ücreti.",
	},
	{"100 TL'ye kadar ücretsiz.", "yüz Türk lirasına kadar ücretsiz.", "yüz Türk lirasına kadar ücretsiz."},
	{
		"25 TL'yle ödeyebilirsiniz.",
		"yirmi beş Türk lirasıyla ödeyebilirsiniz.",
		"yirmi beş Türk lirasıyla ödeyebilirsiniz.",
	},
	{
		"49,90 TL'ye alabilirsiniz.",
		"kırk dokuz Türk lirası doksan kuruşa alabilirsiniz.",
		"kırk dokuz Türk lirası doksan kuruşa alabilirsiniz.",
	},
	{
		"Fiyat 25,50 TL'dir.",
		"Fiyat yirmi beş Türk lirası elli kuruştur.",
		"Fiyat yirmi beş Türk lirası elli kuruştur.",
	},
	{
		"100 TL 3 taksit yapabiliriz.",
		"yüz Türk lirası 3 taksit yapabiliriz.",
		"yüz Türk lirası üç taksit yapabiliriz.",
	},
	{
		"Fiyatlar:\n1. Kahve: 50 TL\n2. Çay: 20 TL",
		"Fiyatlar:\n1. Kahve: elli Türk lirası\n2. Çay: yirmi Türk lirası",
		"Fiyatlar:\nbir. Kahve: elli Türk lirası\niki. Çay: yirmi Türk lirası",
	},
	{
		"Fiyat 10-20 TL arasında.",
		"Fiyat on ile yirmi Türk lirası arasında.",
		"Fiyat on ile yirmi Türk lirası arasında.",
	},
	{
		"Bakiyeniz -15,20 TL.",
		"Bakiyeniz eksi on beş Türk lirası yirmi kuruş.",
		"Bakiyeniz eksi on beş Türk lirası yirmi kuruş.",
	},
	{"Ürün 5 $'a satılıyor.", "Ürün beş dolara satılıyor.", "Ürün beş dolara satılıyor."},
	{"Kargo 10 €'yu geçmez.", "Kargo on avroyu geçmez.", "Kargo on avroyu geçmez."},
	{"KDV'si %20.", "K D V'si yüzde yirmi.", "katma değer vergisi yüzde yirmi."},
	{"KDV'siz fiyat 100 TL.", "K D V'siz fiyat yüz Türk lirası.", "katma değer vergisiz fiyat yüz Türk lirası."},
	{"%18 KDV dahildir.", "yüzde on sekiz K D V dahildir.", "yüzde on sekiz katma değer vergisi dahildir."},
	{"%50'ye varan indirim var.", "yüzde elliye varan indirim var.", "yüzde elliye varan indirim var."},
	{"Paketiniz 3 GB'ye kadar.", "Paketiniz üç gigabayta kadar.", "Paketiniz üç gigabayta kadar."},
	{"Paket 5 kg'ı geçmemeli.", "Paket beş kilogramı geçmemeli.", "Paket beş kilogramı geçmemeli."},
	{"5 V adaptör kullanın.", "beş volt adaptör kullanın.", "beş volt adaptör kullanın."},
	{"Hava bugün 25 °C.", "Hava bugün yirmi beş derece Santigrat.", "Hava bugün yirmi beş derece Santigrat."},
	{"Mağaza 5 km uzakta.", "Mağaza beş kilometre uzakta.", "Mağaza beş kilometre uzakta."},
	{"Uçuşunuz 1h 30m sürüyor.", "Uçuşunuz bir saat otuz dakika sürüyor.", "Uçuşunuz bir saat otuz dakika sürüyor."},
	{"Kargonuz 2-3 gün içinde gelir.", "Kargonuz 2-3 gün içinde gelir.", "Kargonuz iki ila üç gün içinde gelir."},
	{"Randevunuz saat 14:30'da.", "Randevunuz saat 14:30'da.", "Randevunuz saat on dört otuzda."},
	{"Mağaza 09:00-17:00 arası açık.", "Mağaza 09:00-17:00 arası açık.", "Mağaza dokuz ile on yedi arası açık."},
	{
		"Son ödeme tarihi 05.03.2026.",
		"Son ödeme tarihi beş Mart iki bin yirmi altı.",
		"Son ödeme tarihi beş Mart iki bin yirmi altı.",
	},
	{"Garanti 2026'da bitiyor.", "Garanti 2026'da bitiyor.", "Garanti iki bin yirmi altıda bitiyor."},
	{"3. taksiti ödeyin.", "3. taksiti ödeyin.", "üçüncü taksiti ödeyin."},
	{"Ofis 4. katta.", "Ofis 4. katta.", "Ofis dördüncü katta."},
	{"Tedavinin 2. günü.", "Tedavinin 2. günü.", "Tedavinin ikinci günü."},
	{"2. haftada arayın.", "2. haftada arayın.", "ikinci haftada arayın."},
	{"3. Taksit ödenmedi.", "3. Taksit ödenmedi.", "üçüncü Taksit ödenmedi."},
	{
		"Taksit sayısı 3. Taksit tutarı 50 TL.",
		"Taksit sayısı 3. Taksit tutarı elli Türk lirası.",
		"Taksit sayısı üç. Taksit tutarı elli Türk lirası.",
	},
	{"Müşteri numaranız 004512.", "Müşteri numaranız 004512.", "Müşteri numaranız 004512."},
	{"IBAN'ınızı söyleyin.", "I B A N'ınızı söyleyin.", "ibanınızı söyleyin."},
	{
		"ali@firma.com.tr adresine yazın.",
		"ali et firma nokta kom nokta te re adresine yazın.",
		"ali et firma nokta kom nokta te re adresine yazın.",
	},
}

func TestTurkishCases(t *testing.T) {
	t.Parallel()
	runCases(t, turkishCases)
}

func TestTurkishEverydaySentences(t *testing.T) {
	t.Parallel()
	runEveryday(t, language.Turkish, turkishEveryday)
}

func TestEveryCategoryTurkishWritesHasCases(t *testing.T) {
	t.Parallel()
	checkEveryCategoryHasCases(t, language.Turkish, turkishCases)
}
