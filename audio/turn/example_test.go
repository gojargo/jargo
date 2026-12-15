package turn_test

import (
	"fmt"

	"github.com/gojargo/jargo/audio/turn"
)

// energyTurn is an end-of-turn analyzer of its own: BaseSmartTurn buffers and
// segments the user's audio, and the analyzer supplies only the prediction.
type energyTurn struct {
	*turn.BaseSmartTurn
}

func newEnergyTurn() *energyTurn {
	t := &energyTurn{}
	t.BaseSmartTurn = turn.NewBaseSmartTurn(t, turn.SmartTurnConfig{})
	return t
}

// PredictEndpoint calls a turn finished when its last sample is quiet.
func (*energyTurn) PredictEndpoint(audio []float32) (turn.Prediction, error) {
	last := audio[len(audio)-1]
	quiet := last < 0.01 && last > -0.01
	if quiet {
		return turn.Prediction{Complete: true, Probability: 0.9}, nil
	}
	return turn.Prediction{Probability: 0.1}, nil
}

func ExampleNewBaseSmartTurn() {
	var a turn.Analyzer = newEnergyTurn()
	a.SetSampleRate(16000)
	if _, err := a.AppendAudio(make([]byte, 640), true); err != nil { // 20 ms of silence counted as speech
		panic(err)
	}

	state, metrics, err := a.AnalyzeEndOfTurn()
	if err != nil {
		panic(err)
	}
	fmt.Println(state, metrics.Probability)
	// Output: complete 0.9
}
