package speech

import "github.com/gojargo/jargo/language"

// geminiTTSLanguages are the languages Gemini TTS has been verified against,
// each under the code it takes for it.
//
//nolint:gochecknoglobals,goconst // read-only lookup table, where codes recur
var geminiTTSLanguages = map[language.Language]string{
	// Afrikaans (Preview)
	language.Afrikaans:   "af-ZA",
	language.AfrikaansZA: "af-ZA",
	// Albanian (Preview)
	language.Albanian:   "sq-AL",
	language.AlbanianAL: "sq-AL",
	// Amharic (Preview)
	language.Amharic:   "am-ET",
	language.AmharicET: "am-ET",
	// Arabic
	language.Arabic:    "ar-EG",
	language.ArabicEG:  "ar-EG",
	language.Arabic001: "ar-001",
	// Armenian (Preview)
	language.Armenian:   "hy-AM",
	language.ArmenianAM: "hy-AM",
	// Azerbaijani (Preview)
	language.Azerbaijani:   "az-AZ",
	language.AzerbaijaniAZ: "az-AZ",
	// Basque (Preview)
	language.Basque:   "eu-ES",
	language.BasqueES: "eu-ES",
	// Belarusian (Preview)
	language.Belarusian:   "be-BY",
	language.BelarusianBY: "be-BY",
	// Bengali (GA)
	language.Bengali:   "bn-BD",
	language.BengaliBD: "bn-BD",
	// Bulgarian (Preview)
	language.Bulgarian:   "bg-BG",
	language.BulgarianBG: "bg-BG",
	// Burmese (Preview)
	language.Burmese:   "my-MM",
	language.BurmeseMM: "my-MM",
	// Catalan (Preview)
	language.Catalan:   "ca-ES",
	language.CatalanES: "ca-ES",
	// Cebuano (Preview)
	language.Cebuano:   "ceb-PH",
	language.CebuanoPH: "ceb-PH",
	// Chinese (Mandarin)
	language.Chinese:   "cmn-CN",
	language.ChineseCN: "cmn-CN",
	language.ChineseTW: "cmn-TW",
	// Croatian (Preview)
	language.Croatian:   "hr-HR",
	language.CroatianHR: "hr-HR",
	// Czech (Preview)
	language.Czech:   "cs-CZ",
	language.CzechCZ: "cs-CZ",
	// Danish (Preview)
	language.Danish:   "da-DK",
	language.DanishDK: "da-DK",
	// Dutch (GA)
	language.Dutch:   "nl-NL",
	language.DutchNL: "nl-NL",
	// English
	language.English:   "en-US",
	language.EnglishUS: "en-US",
	language.EnglishAU: "en-AU",
	language.EnglishGB: "en-GB",
	language.EnglishIN: "en-IN",
	// Estonian (Preview)
	language.Estonian:   "et-EE",
	language.EstonianEE: "et-EE",
	// Filipino (Preview)
	language.Filipino:   "fil-PH",
	language.FilipinoPH: "fil-PH",
	// Finnish (Preview)
	language.Finnish:   "fi-FI",
	language.FinnishFI: "fi-FI",
	// French
	language.French:   "fr-FR",
	language.FrenchFR: "fr-FR",
	language.FrenchCA: "fr-CA",
	// Galician (Preview)
	language.Galician:   "gl-ES",
	language.GalicianES: "gl-ES",
	// Georgian (Preview)
	language.Georgian:   "ka-GE",
	language.GeorgianGE: "ka-GE",
	// German (GA)
	language.German:   "de-DE",
	language.GermanDE: "de-DE",
	// Greek (Preview)
	language.Greek:   "el-GR",
	language.GreekGR: "el-GR",
	// Gujarati (Preview)
	language.Gujarati:   "gu-IN",
	language.GujaratiIN: "gu-IN",
	// Haitian Creole (Preview)
	language.HaitianCreole:   "ht-HT",
	language.HaitianCreoleHT: "ht-HT",
	// Hebrew (Preview)
	language.Hebrew:   "he-IL",
	language.HebrewIL: "he-IL",
	// Hindi (GA)
	language.Hindi:   "hi-IN",
	language.HindiIN: "hi-IN",
	// Hungarian (Preview)
	language.Hungarian:   "hu-HU",
	language.HungarianHU: "hu-HU",
	// Icelandic (Preview)
	language.Icelandic:   "is-IS",
	language.IcelandicIS: "is-IS",
	// Indonesian (GA)
	language.Indonesian:   "id-ID",
	language.IndonesianID: "id-ID",
	// Italian (GA)
	language.Italian:   "it-IT",
	language.ItalianIT: "it-IT",
	// Japanese (GA)
	language.Japanese:   "ja-JP",
	language.JapaneseJP: "ja-JP",
	// Javanese (Preview)
	language.Javanese:   "jv-JV",
	language.JavaneseJV: "jv-JV",
	// Kannada (Preview)
	language.Kannada:   "kn-IN",
	language.KannadaIN: "kn-IN",
	// Konkani (Preview)
	language.Konkani:   "kok-IN",
	language.KonkaniIN: "kok-IN",
	// Korean (GA)
	language.Korean:   "ko-KR",
	language.KoreanKR: "ko-KR",
	// Lao (Preview)
	language.Lao:   "lo-LA",
	language.LaoLA: "lo-LA",
	// Latin (Preview)
	language.Latin:   "la-VA",
	language.LatinVA: "la-VA",
	// Latvian (Preview)
	language.Latvian:   "lv-LV",
	language.LatvianLV: "lv-LV",
	// Lithuanian (Preview)
	language.Lithuanian:   "lt-LT",
	language.LithuanianLT: "lt-LT",
	// Luxembourgish (Preview)
	language.Luxembourgish:   "lb-LU",
	language.LuxembourgishLU: "lb-LU",
	// Macedonian (Preview)
	language.Macedonian:   "mk-MK",
	language.MacedonianMK: "mk-MK",
	// Maithili (Preview)
	language.Maithili:   "mai-IN",
	language.MaithiliIN: "mai-IN",
	// Malagasy (Preview)
	language.Malagasy:   "mg-MG",
	language.MalagasyMG: "mg-MG",
	// Malay (Preview)
	language.Malay:   "ms-MY",
	language.MalayMY: "ms-MY",
	// Malayalam (Preview)
	language.Malayalam:   "ml-IN",
	language.MalayalamIN: "ml-IN",
	// Marathi (GA)
	language.Marathi:   "mr-IN",
	language.MarathiIN: "mr-IN",
	// Mongolian (Preview)
	language.Mongolian:   "mn-MN",
	language.MongolianMN: "mn-MN",
	// Nepali (Preview)
	language.Nepali:   "ne-NP",
	language.NepaliNP: "ne-NP",
	// Norwegian
	language.Norwegian:          "nb-NO",
	language.NorwegianBokmal:    "nb-NO",
	language.NorwegianBokmalNO:  "nb-NO",
	language.NorwegianNynorsk:   "nn-NO",
	language.NorwegianNynorskNO: "nn-NO",
	// Odia (Preview)
	language.Odia:   "or-IN",
	language.OdiaIN: "or-IN",
	// Pashto (Preview)
	language.Pashto:   "ps-AF",
	language.PashtoAF: "ps-AF",
	// Persian (Preview)
	language.Persian:   "fa-IR",
	language.PersianIR: "fa-IR",
	// Polish (GA)
	language.Polish:   "pl-PL",
	language.PolishPL: "pl-PL",
	// Portuguese
	language.Portuguese:   "pt-BR",
	language.PortugueseBR: "pt-BR",
	language.PortuguesePT: "pt-PT",
	// Punjabi (Preview)
	language.Punjabi:   "pa-IN",
	language.PunjabiIN: "pa-IN",
	// Romanian (GA)
	language.Romanian:   "ro-RO",
	language.RomanianRO: "ro-RO",
	// Russian (GA)
	language.Russian:   "ru-RU",
	language.RussianRU: "ru-RU",
	// Serbian (Preview)
	language.Serbian:   "sr-RS",
	language.SerbianRS: "sr-RS",
	// Sindhi (Preview)
	language.Sindhi:   "sd-IN",
	language.SindhiIN: "sd-IN",
	// Sinhala (Preview)
	language.Sinhala:   "si-LK",
	language.SinhalaLK: "si-LK",
	// Slovak (Preview)
	language.Slovak:   "sk-SK",
	language.SlovakSK: "sk-SK",
	// Slovenian (Preview)
	language.Slovenian:   "sl-SI",
	language.SlovenianSI: "sl-SI",
	// Spanish
	language.Spanish:    "es-ES",
	language.SpanishES:  "es-ES",
	language.Spanish419: "es-419",
	language.SpanishMX:  "es-MX",
	// Swahili (Preview)
	language.Swahili:   "sw-KE",
	language.SwahiliKE: "sw-KE",
	// Swedish (Preview)
	language.Swedish:   "sv-SE",
	language.SwedishSE: "sv-SE",
	// Tamil (GA)
	language.Tamil:   "ta-IN",
	language.TamilIN: "ta-IN",
	// Telugu (GA)
	language.Telugu:   "te-IN",
	language.TeluguIN: "te-IN",
	// Thai (GA)
	language.Thai:   "th-TH",
	language.ThaiTH: "th-TH",
	// Turkish (GA)
	language.Turkish:   "tr-TR",
	language.TurkishTR: "tr-TR",
	// Ukrainian (GA)
	language.Ukrainian:   "uk-UA",
	language.UkrainianUA: "uk-UA",
	// Urdu (Preview)
	language.Urdu:   "ur-PK",
	language.UrduPK: "ur-PK",
	// Vietnamese (GA)
	language.Vietnamese:   "vi-VN",
	language.VietnameseVN: "vi-VN",
}

// geminiTTSLanguage names a language the way Gemini TTS does. A language the
// table does not list is passed on as its full code, and logged.
func geminiTTSLanguage(l language.Language) string {
	return language.Resolve(l, geminiTTSLanguages, false)
}
