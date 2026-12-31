package text_test

import (
	"testing"

	"github.com/gojargo/jargo/language"
)

// Spanish: what each transform should say.

// spanishCases is what each transform should say in Spanish.
//
//nolint:gochecknoglobals // test table
var spanishCases = []transformCases{
	{"ExpandNumbers", []spokenCase{
		// A number grouped with spaces is left whole, not read as two.
		{language.Spanish, "Son 10 000 personas", "Son 10 000 personas"},
		{language.Spanish, "Tengo 42 manzanas", "Tengo cuarenta y dos manzanas"},
		{language.Spanish, "Son 1.234,5 kilos", "Son mil doscientos treinta y cuatro coma cinco kilos"},
		// Before "mil", "uno" shortens.
		{language.Spanish, "Unos 21.000 habitantes", "Unos veintiún mil habitantes"},
		{language.Spanish, "Hace -5 grados", "Hace menos cinco grados"},
		// A number that would agree with the noun after it is left as written.
		{language.Spanish, "Hay 21 personas", "Hay 21 personas"},
		{language.Spanish, "Hay 200 personas", "Hay 200 personas"},
		{language.SpanishMX, "Tome 1 tableta", "Tome 1 tableta"},
		{language.Spanish, "Cuesta 1.500 euros", "Cuesta mil quinientos euros"},
		{language.Spanish, "Cuesta 21 euros o 200 libras", "Cuesta 21 euros o 200 libras"},
		{language.Spanish, "El 1 de mayo", "El uno de mayo"},
		{language.Spanish, "Somos 21", "Somos veintiuno"},
		{language.Spanish, "Son 1,5 litros", "Son uno coma cinco litros"},
		{language.Spanish, "Solo ,5", "Solo cero coma cinco"},
		{language.Spanish, "Versión 1.2.3", "Versión 1.2.3"},
		{language.SpanishAR, "Mide 3,5 metros", "Mide tres coma cinco metros"},
		{language.SpanishMX, "Mide 3.5 metros", "Mide tres punto cinco metros"},
		{language.SpanishUS, "Son 1,000 personas", "Son mil personas"},
		// A number written in the other convention is left whole.
		{language.Spanish, "Mide 3.5 metros", "Mide 3.5 metros"},
		{language.SpanishMX, "Mide 3,5 metros", "Mide 3,5 metros"},
		{language.SpanishMX, "Son 1.234,56 metros", "Son 1.234,56 metros"},
		// An amount that may be thousands is left whole; a number alone is a decimal.
		{language.Spanish, "Son $1,500 y 1,500 €", "Son $1,500 y 1,500 €"},
		{language.Spanish, "Pesa 1,500", "Pesa uno coma cinco cero cero"},
		// A date that isn't one is left whole.
		{language.Spanish, "El 31/02/2026", "El 31/02/2026"},
		// An ordinal is left whole whatever follows its mark; a mark glued to a letter isn't one.
		{language.Spanish, "Vive en el 3.º piso.", "Vive en el 3.º piso."},
		{language.Spanish, "Es la 1.ª vez", "Es la 1.ª vez"},
		{language.SpanishMX, "Quedó en 1.er lugar.", "Quedó en 1.er lugar."},
		{language.Spanish, "Vive en la 5.ª Avenida", "Vive en la 5.ª Avenida"},
		{language.Spanish, "Llegó 1.º.", "Llegó 1.º."},
		{language.Spanish, "Vive en el 2.ºB", "Vive en el dos.ºB"},
	}},
	{"ExpandNumbers(WithDigitCutoff(2025))", []spokenCase{
		{language.Spanish, "Código 2030,5", "Código 2 0 3 0 coma 5"},
	}},
	{"ExpandPercentages", []spokenCase{
		{language.Spanish, "Sube un 12,5 %", "Sube un doce coma cinco por ciento"},
		{language.Spanish, "Un 1.000 % más", "Un mil por ciento más"},
		{language.Spanish, "Baja un -3 %", "Baja un menos tres por ciento"},
		{language.Spanish, "Solo ,5 %", "Solo cero coma cinco por ciento"},
		{language.Spanish, "De 5-10 %", "De 5 a diez por ciento"},
		{language.Spanish, "En 2023 100 % de ellos", "En 2023 cien por ciento de ellos"},
		{language.Spanish, "Un 21.000 %", "Un veintiún mil por ciento"},
		{language.SpanishAR, "Sube un 12,5 %", "Sube un doce coma cinco por ciento"},
		{language.SpanishMX, "Sube un 12.5 %", "Sube un doce punto cinco por ciento"},
		{language.SpanishUS, "Sube un 3.5%", "Sube un tres punto cinco por ciento"},
		// A number written in the other convention is left whole.
		{language.Spanish, "Sube un 12.5 %", "Sube un 12.5 %"},
		{language.SpanishMX, "Sube un 12,5 %", "Sube un 12,5 %"},
	}},
	{"ExpandPercentages(true)", []spokenCase{
		{language.Spanish, "Sube un 1,10 %", "Sube un uno coma uno cero por ciento"},
	}},
	{"ExpandCurrency", []spokenCase{
		{language.Spanish, "2.50-3.50 €", "2.50 a 3.50 €"},
		{language.Spanish, "Cuesta 500 US$", "Cuesta quinientos dólares"},
		{
			language.Spanish,
			"Cuesta 1 234,50 €",
			"Cuesta mil doscientos treinta y cuatro euros con cincuenta céntimos",
		},
		{language.Spanish, "Son 10 000 €", "Son diez mil euros"},
		// A year can't start a number grouped with spaces.
		{language.Spanish, "En 2023 500 € más", "En 2023 quinientos euros más"},
		{language.Spanish, "Recaudó 2,5 millones €", "Recaudó dos coma cinco millones de euros"},
		{language.Spanish, "Recaudó 1 millón €", "Recaudó un millón de euros"},
		// The symbol is written before or after the amount.
		{language.Spanish, "Cuesta 42,50 €", "Cuesta cuarenta y dos euros con cincuenta céntimos"},
		{language.Spanish, "Cuesta €42,50", "Cuesta cuarenta y dos euros con cincuenta céntimos"},
		{
			language.Spanish,
			"Son 1.234,56 €",
			"Son mil doscientos treinta y cuatro euros con cincuenta y seis céntimos",
		},
		// The number agrees with the currency's gender.
		{language.Spanish, "Son 21 €", "Son veintiún euros"},
		{language.Spanish, "Son 1 €", "Son un euro"},
		{language.Spanish, "Son £21", "Son veintiuna libras"},
		{language.Spanish, "Son £200", "Son doscientas libras"},
		// A round million takes "de" before the currency.
		{language.Spanish, "Son 1.000.000 €", "Son un millón de euros"},
		{language.Spanish, "Ganó $2,5 millones", "Ganó dos coma cinco millones de dólares"},
		{language.Spanish, "Ganó $3 mil millones", "Ganó tres mil millones de dólares"},
		{language.Spanish, "Ganó £200 mil", "Ganó doscientas mil libras"},
		{language.Spanish, "Ganó $21 millones", "Ganó veintiún millones de dólares"},
		// An amount of one takes the singular scale, and "mil" alone.
		{language.Spanish, "Ganó $1 mil millones", "Ganó mil millones de dólares"},
		{language.Spanish, "Entre $1-2 millones", "Entre un millón de dólares a dos millones de dólares"},
		{language.Spanish, "Entre $1-3 mil millones", "Entre mil millones de dólares a tres mil millones de dólares"},
		// Ranges and negative amounts.
		{language.Spanish, "De $10-20", "De diez dólares a veinte dólares"},
		{language.Spanish, "De 10-20 €", "De diez a veinte euros"},
		{language.Spanish, "De 1-2 £", "De una a dos libras"},
		{language.Spanish, "De 21-31 €", "De veintiuno a treinta y un euros"},
		{language.Spanish, "Baja -5 €", "Baja menos cinco euros"},
		{language.Spanish, "Baja de 5 € -2 €", "Baja de cinco euros menos dos euros"},
		{language.Spanish, "De 5 €–10 €", "De cinco euros a diez euros"},
		// A symbol belongs to the amount before it, unless it touches the next number.
		{language.Spanish, "Son 2€ 3 veces", "Son dos euros 3 veces"},
		{language.Spanish, "El plan 1 $20", "El plan 1 veinte dólares"},
		{language.Spanish, "Son $ 5", "Son cinco dólares"},
		{language.Spanish, "Son US$5", "Son cinco dólares"},
		// "$" is the dollar in the United States, and the peso where the peso is
		// the currency.
		{language.SpanishUS, "Cuesta $1,234", "Cuesta mil doscientos treinta y cuatro dólares"},
		{language.SpanishUS, "Cuesta $2.99", "Cuesta dos dólares con noventa y nueve centavos"},
		{language.SpanishMX, "Cuesta $42.50", "Cuesta cuarenta y dos pesos con cincuenta centavos"},
		{language.SpanishMX, "Cuesta US$42.50", "Cuesta cuarenta y dos dólares con cincuenta centavos"},
		{language.SpanishAR, "Cuesta $42,50", "Cuesta cuarenta y dos pesos con cincuenta centavos"},
		// The currency's name after the amount isn't said twice.
		{language.SpanishMX, "Cuesta $500 pesos", "Cuesta quinientos pesos"},
		{language.SpanishMX, "Cuesta $1 peso", "Cuesta un peso"},
		{language.SpanishMX, "Son $5 millones de pesos", "Son cinco millones de pesos"},
		{language.SpanishMX, "Cuesta $20.50 pesos", "Cuesta veinte pesos con cincuenta centavos"},
		{language.SpanishMX, "Cuesta $500 MXN", "Cuesta quinientos pesos"},
		{language.Spanish, "Cuesta 20 € euros", "Cuesta veinte euros"},
		// It says which currency a "$" is, in a range too.
		{language.SpanishMX, "Cuesta $20 dólares", "Cuesta veinte dólares"},
		{language.SpanishMX, "Cuesta $20 USD", "Cuesta veinte dólares"},
		{language.Spanish, "Cuesta $20 pesos", "Cuesta veinte pesos"},
		{language.SpanishMX, "De $10-20 dólares", "De diez dólares a veinte dólares"},
		{language.SpanishMX, "De $10 a $20 USD", "De diez dólares a veinte dólares"},
		// The first "$" may be either currency.
		{language.SpanishMX, "Entre $10 y $20 dólares", "Entre $10 y veinte dólares"},
		{language.SpanishMX, "Entre $10 y $20 pesos", "Entre diez pesos y veinte pesos"},
		{language.SpanishMX, "Son 20 USD o USD 30", "Son veinte dólares o treinta dólares"},
		{language.Spanish, "Cuesta $1,500 pesos", "Cuesta $1,500 pesos"},
		// An amount written in the other convention is left whole.
		{language.Spanish, "Cuesta $42.50", "Cuesta $42.50"},
		{language.SpanishMX, "Son 42,50 €", "Son 42,50 €"},
		{language.SpanishMX, "Cuesta $42,50", "Cuesta $42,50"},
		{language.SpanishMX, "Son $2,5 millones", "Son $2,5 millones"},
		// Three digits after the decimal separator may be thousands.
		{language.Spanish, "Cuesta $1,500", "Cuesta $1,500"},
		{language.Spanish, "Cuesta 1,500 €", "Cuesta 1,500 €"},
		{language.SpanishMX, "Cuesta $1.500", "Cuesta $1.500"},
		{language.Spanish, "Cuesta $0,005", "Cuesta cero coma cero cero cinco dólares"},
		{language.Spanish, "Son $1,234 millones", "Son uno coma dos tres cuatro millones de dólares"},
	}},
	{"ExpandUnits", []spokenCase{
		// A whole number agrees with the unit; a decimal is left as written.
		{language.Spanish, "Solo 1 km", "Solo un kilómetro"},
		{language.Spanish, "Corre 200 mi", "Corre doscientas millas"},
		{language.Spanish, "Son 21 lb", "Son veintiuna libras"},
		{language.Spanish, "Faltan 2,5 km", "Faltan 2,5 kilómetros"},
		{language.Spanish, "Pesa 1,0 kg", "Pesa 1,0 kilogramos"},
		{language.Spanish, "Usa 200 g de harina", "Usa doscientos gramos de harina"},
		{language.Spanish, "Mide 1,75 m", "Mide 1,75 metros"},
		{language.Spanish, "Bebe 2 l de agua", "Bebe dos litros de agua"},
		{language.Spanish, "Mide 1.500 km", "Mide 1.500 kilómetros"},
		{language.Spanish, "Hay 1.001 km", "Hay 1.001 kilómetros"},
		{language.Spanish, "Hay 10 001 km", "Hay 10 001 kilómetros"},
		{language.Spanish, "Distancia:\n1 mi", "Distancia:\nuna milla"},
		// A round million takes "de" before the unit.
		{language.Spanish, "Son 1000000 km", "Son un millón de kilómetros"},
		{language.Spanish, "Corre a 100 km/h", "Corre a cien kilómetros por hora"},
		{language.Spanish, "Hace 1 °C", "Hace un grado Celsius"},
		{language.Spanish, "Bajó a -5 °C", "Bajó a menos cinco grados Celsius"},
		// The first number of a range agrees with the unit after the second.
		{language.Spanish, "Entre 5-10 km", "Entre cinco a diez kilómetros"},
		{language.Spanish, "De 1-2 mi", "De una a dos millas"},
		// Followed by "a", not by its noun, a masculine number keeps its full form.
		{language.Spanish, "De 1-2 km", "De uno a dos kilómetros"},
		{language.Spanish, "De 21-31 mi", "De veintiuna a treinta y una millas"},
		// Thousands grouped with a space are left whole.
		{language.Spanish, "Son 10 000 km", "Son 10 000 kilómetros"},
		{language.Spanish, "En 2023 200 mi", "En 2023 doscientas millas"},
		// "mi" before a noun is "my".
		{language.Spanish, "En 2020 mi padre se jubiló", "En 2020 mi padre se jubiló"},
		{language.Spanish, "A las 5 mi hermano llega", "A las 5 mi hermano llega"},
		{language.Spanish, "Está a 5 mi de aquí", "Está a cinco millas de aquí"},
		{language.Spanish, "Son 5-10 mi al norte", "Son cinco a diez millas al norte"},
		{language.SpanishMX, "Faltan 2.5 km", "Faltan 2.5 kilómetros"},
		// "m" is minutes in a duration, and meters anywhere else.
		{language.Spanish, "Dura 1h30m", "Dura una hora treinta minutos"},
		{language.Spanish, "Dura 21 h 1 m", "Dura veintiuna horas un minuto"},
		{language.Spanish, "Dura 3m 12,5s", "Dura tres minutos 12,5 segundos"},
		{language.Spanish, "Corre 100 m en 12 s", "Corre cien metros en 12 s"},
	}},
	{"EmailToSpeech", []spokenCase{
		{
			language.SpanishMX,
			"Escribe a ana_lopez-g+news@mi-empresa.com.mx",
			"Escribe a ana guion bajo lopez guion g más news arroba mi guion empresa punto com punto mx",
		},
	}},
	{"NormalizeDates", []spokenCase{
		// A numeric date puts the day first.
		{language.Spanish, "El 10/05/2023", "El diez de mayo de dos mil veintitrés"},
		{language.Spanish, "El 2023-05-10", "El diez de mayo de dos mil veintitrés"},
		{language.Spanish, "El 21-12-1999", "El veintiuno de diciembre de mil novecientos noventa y nueve"},
		{language.Spanish, "El 05/13/2023", "El 05/13/2023"},
		// Panama and Puerto Rico put the month first.
		{language.SpanishPA, "El 05/10/2023", "El diez de mayo de dos mil veintitrés"},
		{language.SpanishPR, "El 05/10/2023", "El diez de mayo de dos mil veintitrés"},
		// Spain says the first of the month "uno", Latin America "primero".
		{language.Spanish, "El 01/01/2000", "El uno de enero de dos mil"},
		{language.SpanishMX, "El 01/01/2000", "El primero de enero de dos mil"},
		{language.SpanishAR, "El 01/01/2000", "El primero de enero de dos mil"},
	}},
	{"NormalizeTimes", []spokenCase{
		{language.Spanish, "La llamada es a las 14:30", "La llamada es a las catorce y treinta"},
		{language.Spanish, "Abre a la 1:00", "Abre a la una en punto"},
		// Without a cue it may not be a time.
		{language.Spanish, "Lee Juan 3:16", "Lee Juan 3:16"},
		{language.Spanish, "Dura 1:30 horas", "Dura 1:30 horas"},
		{language.Spanish, "Sale a las 9:30 horas", "Sale a las nueve y treinta horas"},
		{language.SpanishMX, "Abre a las 9:00 a. m.", "Abre a las 9:00 a. m."},
		{language.Spanish, "Abre de 9:00 a 17:30", "Abre de nueve en punto a diecisiete y treinta"},
		{language.SpanishMX, "Cierra a las 21:05", "Cierra a las veintiuna y cinco"},
		{language.Spanish, "Abre de 9:00 - 17:30", "Abre de nueve en punto a diecisiete y treinta"},
	}},
	{"ExpandOrdinals", []spokenCase{
		{language.Spanish, "Vive en el 1.º piso", "Vive en el primer piso"},
		{language.Spanish, "Vive en el 3.er piso", "Vive en el tercer piso"},
		{language.SpanishMX, "Vive en el 1er piso", "Vive en el primer piso"},
		{language.Spanish, "Llegó 1.º", "Llegó primero"},
		// Shortened only before its noun.
		{language.Spanish, "El 1.º de mayo", "El primero de mayo"},
		{language.Spanish, "Quedó 3.º y ganó", "Quedó tercero y ganó"},
		{language.Spanish, "Quedó 3.º ayer", "Quedó tercero ayer"},
		{language.Spanish, "Vive en el 11.º piso", "Vive en el undécimo piso"},
		{language.Spanish, "La 12.ª edición", "La duodécima edición"},
		{language.Spanish, "El 111.º aniversario", "El centésimo undécimo aniversario"},
		{language.Spanish, "Es la 3.ª vez", "Es la tercera vez"},
		{language.Spanish, "La 21.ª edición", "La vigésima primera edición"},
	}},
	{"VoiceFormatter(all)", []spokenCase{
		{language.Spanish, "La 2.ª cita es a las 9:30", "La segunda cita es a las nueve y treinta"},
	}},
	{"VoiceFormatter", []spokenCase{
		{
			language.Spanish,
			"Un 15 % de $40 para ana@empresa.es",
			"Un quince por ciento de cuarenta dólares para ana arroba empresa punto es",
		},
	}},
}

// spanishEveryday is sentences a bot commonly says: as written, by default, and
// with every option on.
//
//nolint:gochecknoglobals // test table
var spanishEveryday = []everydaySentence{
	{
		"El total es 42,50 €.",
		"El total es cuarenta y dos euros con cincuenta céntimos.",
		"El total es cuarenta y dos euros con cincuenta céntimos.",
	},
	{
		"El café cuesta 2 € y el té 3 €.",
		"El café cuesta dos euros y el té tres euros.",
		"El café cuesta dos euros y el té tres euros.",
	},
	{
		"El plan cuesta 10 € al mes durante 12 meses.",
		"El plan cuesta diez euros al mes durante 12 meses.",
		"El plan cuesta diez euros al mes durante doce meses.",
	},
	{"Son 12 € 3 meses.", "Son doce euros 3 meses.", "Son doce euros tres meses."},
	{"Son 100 US$ 3 meses.", "Son cien dólares 3 meses.", "Son cien dólares tres meses."},
	{"Cuesta entre 10-20 €.", "Cuesta entre diez a veinte euros.", "Cuesta entre diez a veinte euros."},
	{
		"Cuesta 10€-20€ por persona.",
		"Cuesta diez euros a veinte euros por persona.",
		"Cuesta diez euros a veinte euros por persona.",
	},
	{
		"Cuesta 10 € - 20 € por persona.",
		"Cuesta diez euros a veinte euros por persona.",
		"Cuesta diez euros a veinte euros por persona.",
	},
	{
		"Los precios son:\n1. Café: 2 €\n2. Té: 3 €\n3. Zumo: 4 €",
		"Los precios son:\n1. Café: dos euros\n2. Té: tres euros\n3. Zumo: cuatro euros",
		"Los precios son:\nuno. Café: dos euros\ndos. Té: tres euros\ntres. Zumo: cuatro euros",
	},
	{"Total: 12 €\n2 cafés y 1 té", "Total: doce euros\n2 cafés y 1 té", "Total: doce euros\ndos cafés y 1 té"},
	{
		"Tu saldo es de -15,20 €.",
		"Tu saldo es de menos quince euros con veinte céntimos.",
		"Tu saldo es de menos quince euros con veinte céntimos.",
	},
	{
		"La casa cuesta 250.000 €.",
		"La casa cuesta doscientos cincuenta mil euros.",
		"La casa cuesta doscientos cincuenta mil euros.",
	},
	{
		"Ganó 2 millones €\n3 veces.",
		"Ganó dos millones de euros\n3 veces.",
		"Ganó dos millones de euros\ntres veces.",
	},
	{
		"Hace 25 °C y faltan 10 km.",
		"Hace veinticinco grados Celsius y faltan diez kilómetros.",
		"Hace veinticinco grados Celsius y faltan diez kilómetros.",
	},
	{
		"Su vuelo dura 1 h 30 min.",
		"Su vuelo dura una hora treinta minutos.",
		"Su vuelo dura una hora treinta minutos.",
	},
	{
		"Tienes un 20 % de descuento.",
		"Tienes un veinte por ciento de descuento.",
		"Tienes un veinte por ciento de descuento.",
	},
	{
		"Su cita es el 15/07/2026 a las 9:30.",
		"Su cita es el quince de julio de dos mil veintiséis a las 9:30.",
		"Su cita es el quince de julio de dos mil veintiséis a las nueve y treinta.",
	},
	{"Es la 2.ª vez que llama.", "Es la 2.ª vez que llama.", "Es la segunda vez que llama."},
	{"Cuesta $1,500.", "Cuesta $1,500.", "Cuesta $1,500."},
	{"Cuesta US$1,500.", "Cuesta US$1,500.", "Cuesta US$1,500."},
	{"Cuesta 1,500 USD.", "Cuesta 1,500 USD.", "Cuesta 1,500 USD."},
	{"Cuesta entre $10 y $20 pesos.", "Cuesta entre $10 y veinte pesos.", "Cuesta entre $10 y veinte pesos."},
	{"Pesa 3.5 kg.", "Pesa 3.5 kilogramos.", "Pesa 3.5 kilogramos."},
	{"Su código es 004512.", "Su código es 004512.", "Su código es 004512."},
}

func TestSpanishCases(t *testing.T) {
	t.Parallel()
	runCases(t, spanishCases)
}

func TestSpanishEverydaySentences(t *testing.T) {
	t.Parallel()
	runEveryday(t, language.Spanish, spanishEveryday)
}

func TestEveryCategorySpanishWritesHasCases(t *testing.T) {
	t.Parallel()
	checkEveryCategoryHasCases(t, language.Spanish, spanishCases)
}
