use core::fmt::{self, Formatter};
use er::*;
use wasm_bindgen::JsValue;

#[derive(ErFormat)]
#[er(fmt = Self::text)]
pub(crate) struct JsData {
    message: String,
    stack: Option<String>,
    file: Option<String>,
    line: Option<u32>,
    column: Option<u32>,
    property_errors: Vec<PropertyError>,
}

#[derive(ErFormat)]
struct PropertyError {
    property: &'static str,
    thrown: String,
}

impl JsData {
    fn has_message(&self, stack: &str) -> bool {
        // Chrome starts with the message. In Firefox a match can just be a function name.
        let header = |text: &str| {
            text.strip_prefix(&self.message)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('\n'))
        };

        self.message.is_empty()
            || header(stack)
            || stack
                .split_once(": ")
                .is_some_and(|(name, text)| !name.contains('\n') && header(text))
    }

    fn text(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match &self.stack {
            Some(stack) if self.has_message(stack) => f.write_str(stack)?,
            Some(stack) => write!(f, "{}\n{stack}", self.message)?,
            None => {
                f.write_str(&self.message)?;
                if let Some(file) = &self.file {
                    write!(f, "\nat {file}")?;
                    if let Some(line) = self.line {
                        write!(f, ":{line}")?;
                    }
                    if let Some(column) = self.column {
                        write!(f, ":{column}")?;
                    }
                }
            }
        }

        for error in &self.property_errors {
            write!(f, "\nreading {} threw {}", error.property, error.thrown)?;
        }

        Ok(())
    }
}

impl From<JsValue> for JsData {
    fn from(value: JsValue) -> Self {
        let mut property_errors = Vec::new();
        let mut property = |key: &'static str| {
            if !value.is_object() && !value.is_function() {
                return JsValue::UNDEFINED;
            }
            match js_sys::Reflect::get(&value, &key.into()) {
                Ok(property) => property,
                Err(thrown) => {
                    property_errors.push(PropertyError {
                        property: key,
                        thrown: format!("{thrown:?}"),
                    });
                    JsValue::UNDEFINED
                }
            }
        };
        let message = value
            .as_string()
            .or_else(|| property("message").as_string())
            .unwrap_or_else(|| format!("{value:?}"));

        Self {
            message,
            stack: property("stack").as_string().filter(|s| !s.is_empty()),
            file: property("filename").as_string(),
            line: property("lineno").as_f64().map(|n| n as u32),
            column: property("colno").as_f64().map(|n| n as u32),
            property_errors,
        }
    }
}
