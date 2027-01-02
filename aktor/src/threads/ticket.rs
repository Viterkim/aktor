use super::{impls::next_id, runtime};
use crate::{js::JsData, work::Work};
use core::{any::type_name, marker::PhantomData, mem::forget};
use er::*;
use js_sys::Array;
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;

/// A ticket for a canvas, port or stream you transferred with [`aktor_ticket`].
/// Call [`take()`](Self::take) in [`aktor_task`](crate::aktor_task),
/// an actor's `start` or a call.
///
/// Don't send a ticket per frame. Each `take()` waits for the page.
///
/// Dropping an unused ticket closes its port or cancels its stream.
/// Microphone tracks stay on the page. Stop them there.
pub struct AktorTicket<T> {
    id: u32,
    maker: u32,
    object: PhantomData<fn() -> T>,
}

#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorTicketError {
    /// The browser can't transfer this object, e.g. a microphone track.
    NotTransferable,
    /// The transfer failed or the page released the object. After a worker crash the page
    /// waits 5 seconds, then closes unclaimed ports and cancels unclaimed streams.
    /// This includes tickets from other workers.
    Gone,
    /// The thread or task stopped while waiting. The ticket is consumed.
    Stopped,
    WrongType,
    /// A blocked worker can't process the page's reply, so the object is lost.
    /// Use an actor or pass an async function to `aktor_task`.
    Blocking,
}

#[diagnostic::on_unimplemented(
    message = "`aktor_ticket` does not support `{Self}`",
    label = "expected a JS object or a tuple of 2 to 8 JS objects"
)]
pub trait AktorTicketObjects<Form>: Sized {
    #[doc(hidden)]
    fn into_objects(self) -> Array;

    #[doc(hidden)]
    fn from_objects(objects: &Array) -> Result<Self, (&'static str, JsValue)>;
}
#[diagnostic::do_not_recommend]
impl<T: JsCast> AktorTicketObjects<()> for T {
    fn into_objects(self) -> Array {
        Array::of1(&self.into())
    }

    fn from_objects(objects: &Array) -> Result<Self, (&'static str, JsValue)> {
        object_at(objects, 0)
    }
}

fn object_at<T: JsCast>(objects: &Array, at: u32) -> Result<T, (&'static str, JsValue)> {
    let object = objects.get(at).dyn_into();
    object.map_err(|other| (type_name::<T>(), other))
}

macro_rules! tuple {
    ($($value:ident $object:ident $at:literal)*) => {
        #[diagnostic::do_not_recommend]
        impl<$($object: JsCast),*> AktorTicketObjects<((),)> for ($($object,)*) {
            fn into_objects(self) -> Array {
                let ($($value,)*) = self;
                let objects: [JsValue; _] = [$($value.into()),*];

                objects.iter().collect()
            }

            fn from_objects(objects: &Array) -> Result<Self, (&'static str, JsValue)> {
                Ok(($(object_at::<$object>(objects, $at)?,)*))
            }
        }
    };
}
macro_rules! tuples {
    ([$($objects:tt)*]) => {
        tuple!($($objects)*);
    };
    ([$($objects:tt)*] $value:ident $object:ident $at:literal $($rest:tt)*) => {
        tuple!($($objects)*);
        tuples!([$($objects)* $value $object $at] $($rest)*);
    };
}
tuples!([a A 0 b B 1] c C 2 d D 3 e E 4 f F 5 g G 6 h H 7);

#[derive(Er)]
struct Refused {
    objects: Vec<String>,
    exception: JsData,
}
/// Transfer a canvas, stream or port to the page.
/// Send the returned [ticket](AktorTicket) to another thread.
/// You can't use the original object anymore. Keep tickets out of an `AudioWorklet`
/// because neither `take` nor drop works there.
///
/// In `aktor_ticket((canvas, stream, port))` put the object most likely to fail first.
/// The browser can detach earlier objects before it refuses one.
///
/// Create stream tickets on the page. The original thread forwards the data,
/// so the stream stalls while that thread sleeps.
pub fn aktor_ticket<T: AktorTicketObjects<Form>, Form>(
    object: T,
) -> Result<AktorTicket<T>, (AktorTicketError, String)> {
    let objects = object.into_objects();
    let id = next_id();

    if let Err(thrown) = runtime::put_ticket(id, &objects) {
        let names: Vec<_> = objects.iter().map(|object| name_of(&object)).collect();
        let refused = Refused::new(names, JsData::from(thrown));
        er_bail!(AktorTicketError::NotTransferable, refused);
    }

    Ok(AktorTicket {
        id,
        maker: runtime::thread(),
        object: PhantomData,
    })
}

#[derive(Er)]
struct WrongObject {
    expected: &'static str,
    got: String,
}
#[derive(Er)]
struct TicketTransferFailed {
    exception: JsData,
}
impl<T> AktorTicket<T> {
    /// Wait for the page to transfer the object to this thread.
    pub async fn take<Form>(self) -> Result<T, (AktorTicketError, String)>
    where
        T: AktorTicketObjects<Form>,
    {
        if Work::current().is_some_and(|work| work.blocks()) {
            er_bail!(
                AktorTicketError::Blocking,
                "a blocked worker cannot process the page's reply. Use an actor or pass an async function to aktor_task"
            );
        }

        let mut pickup = Pickup {
            request: runtime::take_ticket(self.id, self.maker),
            received: false,
        };
        let arriving = JsFuture::from(pickup.request.object());
        // `pickup` handles cancellation. Dropping the ticket would release the object twice.
        forget(self);

        let objects: Array = match Work::unless_cut(arriving).await {
            Some(Ok(objects)) if objects.is_undefined() => {
                er_bail!(
                    AktorTicketError::Gone,
                    "the page could not deliver the ticket's objects"
                );
            }
            Some(Ok(objects)) => objects.unchecked_into(),
            Some(Err(thrown)) => {
                let lost = TicketTransferFailed::new(JsData::from(thrown));
                er_bail!(AktorTicketError::Gone, lost);
            }
            None => er_bail!(AktorTicketError::Stopped),
        };

        match T::from_objects(&objects) {
            Ok(object) => {
                pickup.received = true;
                Ok(object)
            }
            Err((expected, object)) => {
                let wrong = WrongObject::new(expected, name_of(&object));
                er_bail!(AktorTicketError::WrongType, wrong)
            }
        }
    }
}
impl<T> Drop for AktorTicket<T> {
    fn drop(&mut self) {
        runtime::drop_ticket(self.id, self.maker);
    }
}

fn name_of(value: &JsValue) -> String {
    match value.dyn_ref::<js_sys::Object>() {
        Some(object) => object.constructor().name().into(),
        None => value.js_typeof().as_string().unwrap_or_default(),
    }
}

struct Pickup {
    request: runtime::Take,
    received: bool,
}
impl Drop for Pickup {
    fn drop(&mut self) {
        if !self.received {
            runtime::leave_ticket(&self.request);
        }
    }
}

shows! {
    [T] AktorTicket<T> (_ticket => object: type_name::<T>());
}
