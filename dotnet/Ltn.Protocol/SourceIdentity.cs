namespace Ltn.Protocol;

public static class SourceIdentity
{
    public static Guid LoadOrCreate(string path)
    {
        path = Path.GetFullPath(path);
        Directory.CreateDirectory(Path.GetDirectoryName(path));
        if (!File.Exists(path))
        {
            var temporary = path + "." + Guid.NewGuid().ToString("N") + ".tmp";
            try
            {
                File.WriteAllText(temporary, Guid.NewGuid().ToString("D"), new System.Text.UTF8Encoding(false));
                try { File.Move(temporary, path); }
                catch (IOException) when (File.Exists(path)) { }
            }
            finally { if (File.Exists(temporary)) File.Delete(temporary); }
        }
        var text = File.ReadAllText(path).Trim().Trim('"');
        if (!Guid.TryParseExact(text, "D", out var id) || id == Guid.Empty)
            throw new InvalidDataException("The source identity file is invalid.");
        return id;
    }
}
