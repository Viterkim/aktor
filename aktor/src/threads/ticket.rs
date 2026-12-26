use super::{impls::next_id, runtime};
use crate::{js::JsData, work::Work};
use core::{any::type_name, marker::PhantomData, mem::forget};
use er::*;
use js_sys::Array;
use wasm_bindgen::{JsCast, JsValue};
use wasm_bindgen_futures::JsFuture;

/// A canvas, a port or a stream can't be sent to another thread, a ticket from [`aktor_ticket`] can. Give it to the
/// body of [`aktor_thread_async`](crate::aktor_thread_async) or a browser task, to an actor's `start` or in a call,
/// and pick the thing up there with [`take()`](Self::take).
///
/// Use it for something you keep and never for a picture per frame. Every pick up asks the page first, so it's late
/// when the page is busy.
///
/// Dropping a ticket closes the port or cancels the stream it was for. The track of a microphone never leaves the
/// page, so stop that one there.
pub struct AktorTicket<T> {
    id: u32,
    /// The page is 0.
    maker: u32,
    object: PhantomData<fn() -> T>,
}

#[derive(Clone, Copy, PartialEq, Eq, Er)]
pub enum AktorTicketError {
    /// The browser can't give this object to another thread, like the track of a microphone.
    NotTransferable,
    /// Nobody has it anymore. After a browser thread crashed you have 5 seconds to use the tickets that are out
    /// for a stream or a port, or the crashed one's would stay open.
    Gone,
    /// The thread or task you wait in is stopped, and the ticket is used up.
    Stopped,
    /// It's another object than the ticket says.
    WrongType,
    /// The thread of an `aktor_thread` can't hear the page's answer, and now the object is gone. Take it in an actor
    /// or an `aktor_thread_async`.
    Blocking,
}

#[diagnostic::on_unimplemented(
    message = "`{Self}` can't have a ticket",
    label = "expected a JS object, or a tuple of up to 8 of them"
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
/// Leave a canvas, a stream or a port with the page and get a [ticket](AktorTicket) for it that you can send to
/// another thread. You can't use the object itself anymore. Things that belong together share one, like
/// `aktor_ticket((canvas, stream, port))`. Keep tickets out of an `AudioWorklet`, it can't take one and dropping it
/// there does nothing.
///
/// When one thing in a tuple can't go to another thread you get no ticket. Put a canvas or a port that somebody could
/// have used already first, because what comes before it can be gone then.
///
/// What comes out of a stream still goes through the thread you call this on, so do it on the page. A worker falls
/// asleep when its body is done, and then the stream stops.
pub fn aktor_ticket<T: AktorTicketObjects<Form>, Form>(
    object: T,
) -> Result<AktorTicket<T>, (AktorTicketError, String)> {
    let objects = object.into_objects();
    let id = next_id();

    if let Err(thrown) = runtime::put_ticket(id, &objects) {
        let names: Vec<_> = objects.iter().map(|object| name_of(&object)).collect();
        let refused = Refused::new(names, JsData::from(thrown));
        return Err(er_new!(AktorTicketError::NotTransferable, refused).er_split());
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
struct LostOnTheWay {
    exception: JsData,
}
impl<T> AktorTicket<T> {
    /// Waits for the page to hand it over.
    pub async fn take<Form>(self) -> Result<T, (AktorTicketError, String)>
    where
        T: AktorTicketObjects<Form>,
    {
        if Work::current().is_some_and(|work| work.blocks()) {
            let why = "an aktor_thread can't wait for the page";
            return Err(er_new!(AktorTicketError::Blocking, why).er_split());
        }

        let mut taking = Taking(Some(runtime::take_ticket(self.id, self.maker)));
        let arriving = match &taking.0 {
            Some(take) => JsFuture::from(take.object()),
            None => crate::message::consumed(),
        };
        // From here on `taking` lets go of the object, the ticket's own drop would do it a second time.
        forget(self);

        let objects: Array = match Work::unless_cut(arriving).await {
            Some(Ok(objects)) if objects.is_undefined() => {
                let why = "the page let go of it";
                return Err(er_new!(AktorTicketError::Gone, why).er_split());
            }
            Some(Ok(objects)) => objects.unchecked_into(),
            Some(Err(thrown)) => {
                let lost = LostOnTheWay::new(JsData::from(thrown));
                return Err(er_new!(AktorTicketError::Gone, lost).er_split());
            }
            None => return Err(er_new!(AktorTicketError::Stopped).er_split()),
        };

        match T::from_objects(&objects) {
            Ok(object) => {
                taking.0 = None;
                Ok(object)
            }
            Err((expected, object)) => {
                let wrong = WrongObject::new(expected, name_of(&object));
                Err(er_new!(AktorTicketError::WrongType, wrong).er_split())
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

/// Dropped half way, the page can still be sending the object and somebody has to stop it.
struct Taking(Option<runtime::Take>);
impl Drop for Taking {
    fn drop(&mut self) {
        if let Some(take) = &self.0 {
            runtime::leave_ticket(take);
        }
    }
}

shows! {
    [T] AktorTicket<T> (_ticket => object: type_name::<T>());
}
