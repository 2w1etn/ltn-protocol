using System.Text.RegularExpressions;

namespace Ltn.Protocol;

internal sealed class StrictJson
{
    private static readonly Regex Token = new(
        @"\G[ \t\r\n]*(?:""(?:(?:[^""\\\x00-\x1f])|\\(?:[""\\/bfnrt]|u[0-9a-fA-F]{4}))*""|-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?|true|false|null|[{}\[\]:,])",
        RegexOptions.CultureInvariant, TimeSpan.FromSeconds(1));
    private readonly string text;
    private int offset;

    private StrictJson(string text) => this.text = text;

    public static void Check(string text)
    {
        var parser = new StrictJson(text);
        parser.Value(parser.Next(), 0);
        for (var i = parser.offset; i < text.Length; i++)
            Wire.Require(text[i] is ' ' or '\r' or '\n' or '\t', "Invalid trailing JSON.");
    }

    private char Next()
    {
        var match = Token.Match(text, offset);
        Wire.Require(match.Success, "Invalid JSON token.");
        offset += match.Length;
        var index = match.Index;
        while (text[index] is ' ' or '\r' or '\n' or '\t') index++;
        return text[index];
    }

    private void Value(char kind, int depth)
    {
        Wire.Require(depth < 32, "JSON nesting limit exceeded.");
        if (kind == '{')
        {
            var next = Next();
            if (next == '}') return;
            while (true)
            {
                Wire.Require(next == '"' && Next() == ':', "Expected JSON property.");
                Value(Next(), depth + 1);
                next = Next();
                if (next == '}') return;
                Wire.Require(next == ',', "Expected JSON object separator.");
                next = Next();
            }
        }
        if (kind == '[')
        {
            var next = Next();
            if (next == ']') return;
            while (true)
            {
                Value(next, depth + 1);
                next = Next();
                if (next == ']') return;
                Wire.Require(next == ',', "Expected JSON array separator.");
                next = Next();
            }
        }
        else if (kind != '{')
        {
            Wire.Require(kind is not (']' or '}' or ',' or ':'), "Expected JSON value.");
        }
    }
}
