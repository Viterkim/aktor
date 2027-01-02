use core::fmt::{self, Formatter};
use er::*;
use wasm_bindgen::JsValue;

#[cfg(aktor_browser_threads)]
use crate::AktorPlace;
#[cfg(any(aktor_browser_threads, aktor_worker_server))]
use crate::report::Panicked;

#[cfg(feature = "web_worker_server")]
thread_local! {
    pub static REPORT_PANIC: core::cell::Cell<Option<fn(Panicked)>> = const { core::cell::Cell::new(None) };
}

#[cfg(any(aktor_browser_threads, aktor_worker_server))]
pub fn report_panic(panic: Panicked) {
    #[cfg(aktor_browser_threads)]
    {
        let place = panic.at.as_ref();
        let file = place.map(|place| place.file.as_str());
        let line = place.map(|place| place.line);
        let column = place.map(|place| place.column);
        let task = crate::work::Work::current_context().map(|work| work.id.0 as u32);
        crate::threads::record_panic(&panic.text, file, line, column, task);
    }

    #[cfg(aktor_worker_server)]
    if let Some(report) = REPORT_PANIC.get() {
        report(panic);
    }
}

// With `panic=abort` the console only says `unreachable`, so JS throws the message.
#[cfg(aktor_browser_threads)]
#[track_caller]
pub fn refuse(message: &str) -> ! {
    if cfg!(panic = "unwind") {
        panic!("{message}");
    }
    wasm_bindgen::throw_str(message)
}

#[derive(Clone, Default, ErFormat)]
#[er(fmt = Self::text)]
pub(crate) struct JsData {
    pub message: String,
    stack: Option<String>,
    file: Option<String>,
    line: Option<u32>,
    column: Option<u32>,
    property_errors: Vec<PropertyError>,
    #[cfg(aktor_browser_threads)]
    #[er(fmt_skip)]
    pub panic: Option<Panicked>,
}

#[derive(Clone, ErFormat)]
struct PropertyError {
    property: &'static str,
    thrown: String,
}

impl JsData {
    #[cfg(aktor_browser_threads)]
    pub fn message(message: String) -> Self {
        Self {
            message,
            ..Self::default()
        }
    }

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
        let has_properties = value.is_object() || value.is_function();
        let mut property = |key: &'static str| {
            if !has_properties {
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

        #[cfg(aktor_browser_threads)]
        let panic = property("panicked").is_truthy().then(|| {
            let place = property("place");
            let part = |key: &str| js_sys::Reflect::get(&place, &key.into()).ok();
            let number = |key| Some(part(key)?.as_f64()? as u32);
            let at = part("file").and_then(|file| {
                Some(AktorPlace {
                    file: file.as_string()?,
                    line: number("line")?,
                    column: number("column")?,
                })
            });

            Panicked {
                text: message.clone(),
                at,
            }
        });

        Self {
            #[cfg(aktor_browser_threads)]
            panic,
            message,
            stack: property("stack").as_string().filter(|s| !s.is_empty()),
            file: property("filename").as_string(),
            line: property("lineno").as_f64().map(|n| n as u32),
            column: property("colno").as_f64().map(|n| n as u32),
            property_errors,
        }
    }
}
