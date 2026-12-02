use er::*;
use wasm_bindgen::JsValue;

#[derive(ErFormat)]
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
            stack: property("stack").as_string(),
            file: property("filename").as_string(),
            line: property("lineno").as_f64().map(|n| n as u32),
            column: property("colno").as_f64().map(|n| n as u32),
            property_errors,
        }
    }
}
