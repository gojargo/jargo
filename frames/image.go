package frames

import "fmt"

// ImageRawData is the image payload an image frame carries: raw pixels, or an
// image already encoded.
type ImageRawData struct {
	// Image is the image's bytes: raw pixels, or an encoded image.
	Image []byte
	// Width and Height are the image's dimensions in pixels.
	Width, Height int
	// Format is the pixel format of raw pixels, such as "RGB" or "RGBA", or
	// the MIME type of an encoded image, such as "image/png". Empty for raw
	// pixels is RGB.
	Format string
}

// FileSourceType says how a FileRawData holds its file.
type FileSourceType string

const (
	// FileSourceBytes is a file held as a base64 data URL.
	FileSourceBytes FileSourceType = "bytes"
	// FileSourceURL is a file held as a URL it can be fetched from.
	FileSourceURL FileSourceType = "url"
)

// FileRawData is the file payload a file frame carries, such as a PDF the user
// sent.
type FileRawData struct {
	// File is a base64 data URL, or a URL, depending on Type.
	File string
	// Type says which of the two File is.
	Type FileSourceType
	// Filename is the file's name, or empty.
	Filename string
	// Format is the file's MIME type, such as "application/pdf".
	Format string
}

// InputFileRawFrame is a file arriving as input, usually from an RTVI client.
// It is a system frame.
type InputFileRawFrame struct {
	BaseSystemFrame
	InputFrameMixin
	FileRawData
}

// NewInputFileRawFrame builds an InputFileRawFrame.
func NewInputFileRawFrame(file string, typ FileSourceType, filename, format string) *InputFileRawFrame {
	return &InputFileRawFrame{
		BaseSystemFrame: NewBaseSystemFrame("InputFileRawFrame"),
		File:            file,
		Type:            typ,
		Filename:        filename,
		Format:          format,
	}
}

// String implements fmt.Stringer.
func (f *InputFileRawFrame) String() string {
	return fmt.Sprintf("%s(pts: %s, type: %s)", f.Name(), formatPTS(f), f.Type)
}

// UserFileRawFrame is a file from a given user, which the assistant context
// aggregator adds to the conversation when AppendToContext is set.
type UserFileRawFrame struct {
	InputFileRawFrame
	// UserID identifies the user the file came from.
	UserID string
	// Text is the text that goes with the file, such as a question about it.
	Text string
	// AppendToContext asks for the file to be added to the conversation.
	AppendToContext bool
	// CustomOptions are options for the LLM provider on how to read the file,
	// such as OpenAI's "detail" or Bedrock's "citations".
	CustomOptions map[string]any
	// RunLLM says whether adding the file to the conversation runs the model.
	// Nil runs it; only an explicit false holds it back.
	RunLLM *bool
}

// NewUserFileRawFrame builds a UserFileRawFrame.
func NewUserFileRawFrame(userID, file string, typ FileSourceType, filename, format string) *UserFileRawFrame {
	return &UserFileRawFrame{
		BaseSystemFrame: NewBaseSystemFrame("UserFileRawFrame"),
		File:            file,
		Type:            typ,
		Filename:        filename,
		Format:          format,
		UserID:          userID,
	}
}

// String implements fmt.Stringer.
func (f *UserFileRawFrame) String() string {
	return fmt.Sprintf("%s(pts: %s, user: %s, format: %s, type: %s, text: %s, append_to_context: %s)",
		f.Name(), formatPTS(f), f.UserID, f.Format, f.Type, f.Text, boolString(f.AppendToContext))
}

// Compile-time interface checks.
var (
	_ SystemFrame = (*InputFileRawFrame)(nil)
	_ SystemFrame = (*UserFileRawFrame)(nil)
)
