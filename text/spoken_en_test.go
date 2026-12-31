package text_test

import (
	"testing"

	"github.com/gojargo/jargo/language"
)

// English: what each transform should say. The transform tests cover English
// in depth; these cases are the template for another language's test file.

// englishCases is what each transform should say in English.
//
//nolint:gochecknoglobals // test table
var englishCases = []transformCases{
	{"ExpandNumbers", []spokenCase{
		{language.English, "I have 42 apples", "I have forty-two apples"},
		{language.English, "It's 1,234.5 km", "It's one thousand, two hundred and thirty-four point five km"},
		{language.EnglishIN, "About 1,00,000 people", "About one hundred thousand people"},
		{language.English, "Version 1.2.3", "Version 1.2.3"},
		{language.English, "Update to version 2.10", "Update to version 2.10"},
		{language.English, "I have 5 100 things", "I have 5 100 things"},
		// A year can't start a number grouped with spaces.
		{
			language.English,
			"In 2023 150 people joined",
			"In two thousand and twenty-three one hundred and fifty people joined",
		},
		{language.English, "It takes 2-3 days", "It takes two-three days"},
		// A code or a date that isn't one is left whole.
		{language.English, "Room 007, code 004512", "Room 007, code 004512"},
		{language.English, "Got 0 of 10, 0.5 left", "Got zero of ten, zero point five left"},
		{language.English, "Due 13/45/2026", "Due 13/45/2026"},
		{language.English, "I have 3. then 4", "I have three. then four"},
	}},
	{"ExpandNumbers(WithDigitCutoff(2025))", []spokenCase{
		{language.English, "Code 2030", "Code 2 0 3 0"},
		{language.English, "Code 004512", "Code 0 0 4 5 1 2"},
	}},
	{"ExpandPercentages", []spokenCase{
		{language.English, "Up 12.5%", "Up twelve point five percent"},
		{language.English, "Down -3%", "Down minus three percent"},
		{language.English, "Up 12,5%", "Up 12,5%"},
		{language.English, "In 2023 100% renewed", "In 2023 one hundred percent renewed"},
		{language.English, "Up 10 000%", "Up 10 000%"},
	}},
	{"ExpandPercentages(true)", []spokenCase{
		{language.English, "Up 1.10%", "Up one point one zero percent"},
	}},
	{"ExpandCurrency", []spokenCase{
		{language.English, "Pay $10 000 now", "Pay $10 000 now"},
		{language.English, "It costs $42.50", "It costs forty-two dollars and fifty cents"},
		{language.English, "It raised $2.5bn", "It raised two point five billion dollars"},
		{language.English, "Only ₹5 lakhs", "Only five lakh rupees"},
		{language.English, "From $10-20", "From ten dollars to twenty dollars"},
		// The currency's name after the amount isn't said twice.
		{language.English, "It costs $5 dollars", "It costs five dollars"},
		{language.English, "It raised $5 million dollars", "It raised five million dollars"},
		{language.English, "It costs $1.50 dollars", "It costs one dollar and fifty cents"},
		{language.English, "Only £1 pound", "Only one pound"},
		{language.English, "From $10-20 dollars", "From ten dollars to twenty dollars"},
		// Another noun is kept.
		{language.English, "A $5 pound of coffee", "A five dollars pound of coffee"},
		{language.English, "Send €5 dollars", "Send five euros dollars"},
	}},
	{"ExpandUnits", []spokenCase{
		{language.English, "It has 5m users", "It has 5m users"},
		{language.English, "It is 5m-10m wide", "It is 5 meters to 10 meters wide"},
		{language.English, "Rolling out 5g networks", "Rolling out 5g networks"},
		{language.English, "Add 2g of salt", "Add 2 grams of salt"},
		{language.English, "In 5 m or 5 V", "In 5 m or 5 V"},
		{language.English, "Only 1km left", "Only 1 kilometer left"},
		{language.English, "It's 1,001 ft or 2,001 km", "It's 1,001 feet or 2,001 kilometers"},
		{language.English, "Up to 1,001 km/h", "Up to 1,001 kilometers per hour"},
		{language.English, "At 2,001°C", "At 2,001 degrees Celsius"},
		{language.English, "Within +/-1 km", "Within +/-1 kilometer"},
		{language.English, "Run 5km at 100kph", "Run 5 kilometers at 100 kilometers per hour"},
		{language.English, "It's 25°C", "It's 25 degrees Celsius"},
		{language.English, "It takes 1h 30m", "It takes 1 hour 30 minutes"},
		{language.English, "The call took 5m 30sec", "The call took 5 minutes 30 seconds"},
	}},
	{"EmailToSpeech", []spokenCase{
		{language.English, "Write to ana@example.com", "Write to ana at example dot com"},
	}},
	{"NormalizeDates", []spokenCase{
		{language.EnglishUS, "Due 05/10/2023", "Due May 10th, twenty twenty-three"},
		{language.EnglishGB, "Due 05/10/2023", "Due October 5th, twenty twenty-three"},
		{language.EnglishIN, "Due 05/10/2023", "Due October 5th, twenty twenty-three"},
		{language.English, "On 05/10/2023", "On May 10th, twenty twenty-three"},
		{language.English, "On 2023-05-10", "On May 10th, twenty twenty-three"},
	}},
	{"NormalizeTimes", []spokenCase{
		{language.English, "The call is at 9:05", "The call is at nine oh five"},
		{language.English, "Open 9:00 to 14:30", "Open nine o'clock to fourteen thirty"},
		{language.English, "Lands at 14:00", "Lands at fourteen hundred"},
		{language.English, "Closes at 00:00", "Closes at midnight"},
		// Not "nine o'clock am".
		{language.English, "Open 9:00 am to 5:00 PM", "Open 9:00 am to 5:00 PM"},
		{language.English, "Call at 9:00 a.m.", "Call at 9:00 a.m."},
		{language.English, "Open 9:00-5:00 pm", "Open 9:00-5:00 pm"},
		{language.English, "Call at 9:30 am", "Call at nine thirty am"},
		{language.English, "At 9:00 a man called", "At nine o'clock a man called"},
		{language.English, "Mixed 3:1 and 25:00", "Mixed 3:1 and 25:00"},
		{language.English, "A 16:10 aspect ratio", "A 16:10 aspect ratio"},
		// Without a cue it may not be a time.
		{language.English, "Read John 3:16", "Read John 3:16"},
		{language.English, "He ran it in 9:58", "He ran it in 9:58"},
		{language.English, "It takes about 1:30 hours", "It takes about 1:30 hours"},
		{language.English, "Doors open 7:30 pm", "Doors open seven thirty pm"},
		{language.English, "Open 9:00-17:30", "Open nine o'clock to seventeen thirty"},
		{language.English, "Open 18:00-00:00", "Open eighteen hundred to midnight"},
	}},
	{"ExpandOrdinals", []spokenCase{
		{language.English, "She finished 3rd", "She finished third"},
		{language.English, "The 21st century", "The twenty-first century"},
		{language.English, "Room 3rds", "Room 3rds"},
	}},
	{"VoiceFormatter", []spokenCase{
		{language.English, "**15%** of $40", "fifteen percent of forty dollars"},
	}},
	{"VoiceFormatter(all)", []spokenCase{
		{language.English, "The 2nd call is at 9:05", "The second call is at nine oh five"},
	}},
}

// englishEveryday is sentences a bot commonly says: as written, by default, and
// with every option on.
//
//nolint:gochecknoglobals // test table
var englishEveryday = []everydaySentence{
	{
		"Your total is $42.50, due on 05/10/2025.",
		"Your total is forty-two dollars and fifty cents, due on May 10th, twenty twenty-five.",
		"Your total is forty-two dollars and fifty cents, due on May tenth, twenty twenty-five.",
	},
	{
		"The plan costs $20-30 a month.",
		"The plan costs twenty dollars to thirty dollars a month.",
		"The plan costs twenty dollars to thirty dollars a month.",
	},
	{"It's $10 for 3 months.", "It's ten dollars for 3 months.", "It's ten dollars for three months."},
	{
		"1. Coffee: $2\n2. Tea: $3\n3. Juice: $4",
		"1. Coffee: two dollars\n2. Tea: three dollars\n3. Juice: four dollars",
		"one. Coffee: two dollars\ntwo. Tea: three dollars\nthree. Juice: four dollars",
	},
	{"The room is 5m wide.", "The room is 5 meters wide.", "The room is five meters wide."},
	{"Keep 2m apart from others.", "Keep 2 meters apart from others.", "Keep two meters apart from others."},
	{"The pool is 5m-10m.", "The pool is 5 meters to 10 meters.", "The pool is five meters to ten meters."},
	{
		"Your flight takes 1h 30m.",
		"Your flight takes 1 hour 30 minutes.",
		"Your flight takes one hour thirty minutes.",
	},
	{"Add 5g of salt.", "Add 5 grams of salt.", "Add five grams of salt."},
	{"We have 5m users on 5g networks.", "We have 5m users on 5g networks.", "We have 5m users on 5g networks."},
	{
		"It's between 20-25°C today.",
		"It's between 20 to 25 degrees Celsius today.",
		"It's between twenty to twenty-five degrees Celsius today.",
	},
	{
		"Your balance is -$15.20.",
		"Your balance is minus fifteen dollars and twenty cents.",
		"Your balance is minus fifteen dollars and twenty cents.",
	},
	{"Delivery takes 2-3 days.", "Delivery takes 2-3 days.", "Delivery takes two-three days."},
	{
		"You save 15-20% this week.",
		"You save 15 to twenty percent this week.",
		"You save fifteen to twenty percent this week.",
	},
	{
		"Your appointment is at 9:30 on 2025-03-14.",
		"Your appointment is at 9:30 on March 14th, twenty twenty-five.",
		"Your appointment is at nine thirty on March fourteenth, twenty twenty-five.",
	},
	{"Your code is 004512.", "Your code is 004512.", "Your code is 004512."},
	{"Call 415-555-0132.", "Call 4 1 5 5 5 5 0 1 3 2.", "Call four one five five five five zero one three two."},
	{
		"The 25 MB file is the 3rd one.",
		"The 25 megabytes file is the 3rd one.",
		"The twenty-five megabytes file is the third one.",
	},
}

func TestEnglishCases(t *testing.T) {
	t.Parallel()
	runCases(t, englishCases)
}

func TestEnglishEverydaySentences(t *testing.T) {
	t.Parallel()
	runEveryday(t, language.English, englishEveryday)
}

func TestEveryCategoryEnglishWritesHasCases(t *testing.T) {
	t.Parallel()
	checkEveryCategoryHasCases(t, language.English, englishCases)
}
