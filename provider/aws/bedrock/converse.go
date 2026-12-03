package bedrock

import (
	"encoding/base64"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/document"
	"github.com/aws/aws-sdk-go-v2/service/bedrockruntime/types"
)

// The request the adapter builds is in the Converse API's JSON shape, which a
// message written for this provider shares. This file reads that shape into
// the SDK's types, which is what the client sends.

// keyCachePoint is the member a cache point is held under, in a message, the
// system blocks and the tools alike.
const keyCachePoint = "cachePoint"

// errShape reports a request part the Converse API has no member for.
var errShape = errors.New("bedrock: not a Converse request shape")

// toMessages reads Converse messages into the SDK's types.
func toMessages(msgs []map[string]any) ([]types.Message, error) {
	out := make([]types.Message, 0, len(msgs))
	for i, m := range msgs {
		role, _ := m[keyRole].(string)
		var blocks []types.ContentBlock
		switch content := m[keyContent].(type) {
		case string:
			blocks = []types.ContentBlock{&types.ContentBlockMemberText{Value: content}}
		case []any:
			blocks = make([]types.ContentBlock, 0, len(content))
			for _, item := range content {
				b, err := toContentBlock(item)
				if err != nil {
					return nil, fmt.Errorf("message %d: %w", i, err)
				}
				blocks = append(blocks, b)
			}
		default:
			return nil, fmt.Errorf("%w: message %d content is %T", errShape, i, content)
		}
		out = append(out, types.Message{Role: types.ConversationRole(role), Content: blocks})
	}
	return out, nil
}

// toContentBlock reads one content block. A block is a map with a single key
// naming its member, such as {"text": "Hello"}.
func toContentBlock(item any) (types.ContentBlock, error) {
	b, ok := item.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: content block is %T", errShape, item)
	}
	switch {
	case has(b, keyText):
		text, _ := b[keyText].(string)
		return &types.ContentBlockMemberText{Value: text}, nil
	case has(b, keyImage):
		img, src, err := media(b[keyImage])
		if err != nil {
			return nil, err
		}
		source, err := imageSource(src)
		return &types.ContentBlockMemberImage{Value: types.ImageBlock{
			Format: types.ImageFormat(str(img, keyFormat)), Source: source,
		}}, err
	case has(b, keyDocument):
		doc, src, err := media(b[keyDocument])
		if err != nil {
			return nil, err
		}
		source, err := documentSource(src)
		return &types.ContentBlockMemberDocument{Value: types.DocumentBlock{
			Name: optStr(doc, keyName), Format: types.DocumentFormat(str(doc, keyFormat)), Source: source,
		}}, err
	case has(b, keyVideo):
		video, src, err := media(b[keyVideo])
		if err != nil {
			return nil, err
		}
		source, err := videoSource(src)
		return &types.ContentBlockMemberVideo{Value: types.VideoBlock{
			Format: types.VideoFormat(str(video, keyFormat)), Source: source,
		}}, err
	case has(b, keyToolUse):
		tu, _ := b[keyToolUse].(map[string]any)
		return &types.ContentBlockMemberToolUse{Value: types.ToolUseBlock{
			ToolUseId: optStr(tu, keyToolUseID), Name: optStr(tu, keyName),
			Input: document.NewLazyDocument(tu["input"]),
		}}, nil
	case has(b, keyToolResult):
		return toolResultBlock(b[keyToolResult])
	case has(b, keyReasoningContent):
		return reasoningBlock(b[keyReasoningContent])
	case has(b, keyCachePoint):
		return &types.ContentBlockMemberCachePoint{Value: cachePoint(b[keyCachePoint])}, nil
	default:
		return nil, fmt.Errorf("%w: content block %v", errShape, keys(b))
	}
}

// toolResultBlock reads a toolResult member, whose content is text, JSON, an
// image or a document.
func toolResultBlock(v any) (types.ContentBlock, error) {
	tr, _ := v.(map[string]any)
	out := types.ToolResultBlock{ToolUseId: optStr(tr, keyToolUseID)}
	if status := str(tr, "status"); status != "" {
		out.Status = types.ToolResultStatus(status)
	}
	items, _ := tr[keyContent].([]any)
	for _, item := range items {
		c, _ := item.(map[string]any)
		switch {
		case has(c, keyText):
			text, _ := c[keyText].(string)
			out.Content = append(out.Content, &types.ToolResultContentBlockMemberText{Value: text})
		case has(c, keyJSON):
			out.Content = append(out.Content, &types.ToolResultContentBlockMemberJson{
				Value: document.NewLazyDocument(c[keyJSON]),
			})
		case has(c, keyImage):
			img, src, err := media(c[keyImage])
			if err != nil {
				return nil, err
			}
			source, err := imageSource(src)
			if err != nil {
				return nil, err
			}
			out.Content = append(out.Content, &types.ToolResultContentBlockMemberImage{Value: types.ImageBlock{
				Format: types.ImageFormat(str(img, keyFormat)), Source: source,
			}})
		case has(c, keyDocument):
			doc, src, err := media(c[keyDocument])
			if err != nil {
				return nil, err
			}
			source, err := documentSource(src)
			if err != nil {
				return nil, err
			}
			out.Content = append(out.Content, &types.ToolResultContentBlockMemberDocument{Value: types.DocumentBlock{
				Name: optStr(doc, keyName), Format: types.DocumentFormat(str(doc, keyFormat)), Source: source,
			}})
		default:
			return nil, fmt.Errorf("%w: tool result content %v", errShape, keys(c))
		}
	}
	return &types.ContentBlockMemberToolResult{Value: out}, nil
}

// reasoningBlock reads a reasoningContent member: reasoning text with its
// signature, or reasoning the provider redacted.
func reasoningBlock(v any) (types.ContentBlock, error) {
	rc, _ := v.(map[string]any)
	if rt, ok := rc[keyReasoningText].(map[string]any); ok {
		return &types.ContentBlockMemberReasoningContent{
			Value: &types.ReasoningContentBlockMemberReasoningText{Value: types.ReasoningTextBlock{
				Text: aws.String(str(rt, keyText)), Signature: optStr(rt, keySignature),
			}},
		}, nil
	}
	if has(rc, "redactedContent") {
		raw, err := rawBytes(rc["redactedContent"])
		return &types.ContentBlockMemberReasoningContent{
			Value: &types.ReasoningContentBlockMemberRedactedContent{Value: raw},
		}, err
	}
	return nil, fmt.Errorf("%w: reasoning content %v", errShape, keys(rc))
}

// media splits an image, document or video member into the member and its
// source.
func media(v any) (map[string]any, map[string]any, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, nil, fmt.Errorf("%w: media block is %T", errShape, v)
	}
	src, _ := m[keySource].(map[string]any)
	return m, src, nil
}

func imageSource(src map[string]any) (types.ImageSource, error) {
	if loc, ok := s3Location(src); ok {
		return &types.ImageSourceMemberS3Location{Value: loc}, nil
	}
	raw, err := rawBytes(src[keyBytes])
	return &types.ImageSourceMemberBytes{Value: raw}, err
}

func documentSource(src map[string]any) (types.DocumentSource, error) {
	if loc, ok := s3Location(src); ok {
		return &types.DocumentSourceMemberS3Location{Value: loc}, nil
	}
	if text, ok := src[keyText].(string); ok {
		return &types.DocumentSourceMemberText{Value: text}, nil
	}
	raw, err := rawBytes(src[keyBytes])
	return &types.DocumentSourceMemberBytes{Value: raw}, err
}

func videoSource(src map[string]any) (types.VideoSource, error) {
	if loc, ok := s3Location(src); ok {
		return &types.VideoSourceMemberS3Location{Value: loc}, nil
	}
	raw, err := rawBytes(src[keyBytes])
	return &types.VideoSourceMemberBytes{Value: raw}, err
}

// s3Location reads a source's s3Location member, reporting whether it has one.
func s3Location(src map[string]any) (types.S3Location, bool) {
	loc, ok := src["s3Location"].(map[string]any)
	if !ok {
		return types.S3Location{}, false
	}
	return types.S3Location{Uri: optStr(loc, "uri"), BucketOwner: optStr(loc, "bucketOwner")}, true
}

// rawBytes reads inline content: raw bytes, or the base64 text they become when
// a message crosses a process boundary as JSON.
func rawBytes(v any) ([]byte, error) {
	switch t := v.(type) {
	case []byte:
		return t, nil
	case string:
		raw, err := base64.StdEncoding.DecodeString(t)
		if err != nil {
			return nil, fmt.Errorf("bedrock: inline bytes: %w", err)
		}
		return raw, nil
	default:
		return nil, fmt.Errorf("%w: inline bytes are %T", errShape, v)
	}
}

// cachePoint reads a cachePoint member.
func cachePoint(v any) types.CachePointBlock {
	cp, _ := v.(map[string]any)
	t := str(cp, keyType)
	if t == "" {
		t = string(types.CachePointTypeDefault)
	}
	return types.CachePointBlock{Type: types.CachePointType(t)}
}

// toSystem reads the system blocks: text, or a cache point.
func toSystem(blocks []map[string]any) ([]types.SystemContentBlock, error) {
	if len(blocks) == 0 {
		return nil, nil
	}
	out := make([]types.SystemContentBlock, 0, len(blocks))
	for _, b := range blocks {
		switch {
		case has(b, keyText):
			text, _ := b[keyText].(string)
			out = append(out, &types.SystemContentBlockMemberText{Value: text})
		case has(b, keyCachePoint):
			out = append(out, &types.SystemContentBlockMemberCachePoint{Value: cachePoint(b[keyCachePoint])})
		default:
			return nil, fmt.Errorf("%w: system block %v", errShape, keys(b))
		}
	}
	return out, nil
}

// toTools reads the tools: tool specs, or a cache point.
func toTools(tools []map[string]any) ([]types.Tool, error) {
	out := make([]types.Tool, 0, len(tools))
	for _, t := range tools {
		switch {
		case has(t, "toolSpec"):
			spec, _ := t["toolSpec"].(map[string]any)
			schema, _ := spec["inputSchema"].(map[string]any)
			ts := types.ToolSpecification{
				Name:        optStr(spec, keyName),
				InputSchema: &types.ToolInputSchemaMemberJson{Value: document.NewLazyDocument(schema[keyJSON])},
			}
			// The API refuses an empty description, so a tool without one is
			// sent with none.
			if d := str(spec, "description"); d != "" {
				ts.Description = aws.String(d)
			}
			out = append(out, &types.ToolMemberToolSpec{Value: ts})
		case has(t, keyCachePoint):
			out = append(out, &types.ToolMemberCachePoint{Value: cachePoint(t[keyCachePoint])})
		default:
			return nil, fmt.Errorf("%w: tool %v", errShape, keys(t))
		}
	}
	return out, nil
}

func has(m map[string]any, key string) bool {
	_, ok := m[key]
	return ok
}

func str(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

// optStr is a string member, or nil when it is missing.
func optStr(m map[string]any, key string) *string {
	if s, ok := m[key].(string); ok {
		return aws.String(s)
	}
	return nil
}

// keys names the members of a block, for an error.
func keys(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
