use std::collections::HashMap;

pub type Options = HashMap<String, Vec<String>>;

pub fn options() -> Result<Options, String> {
    let mut result: Options = HashMap::new();
    let mut args = std::env::args().skip(1);
    while let Some(option) = args.next() {
        let value = args.next().ok_or_else(|| format!("Missing value for {option}"))?;
        result.entry(option).or_default().push(value);
    }
    Ok(result)
}

#[allow(dead_code)]
pub fn option<'a>(options: &'a Options, name: &str, fallback: &'a str) -> &'a str {
    options.get(name).and_then(|values| values.last()).map_or(fallback, |value| value.as_str())
}
