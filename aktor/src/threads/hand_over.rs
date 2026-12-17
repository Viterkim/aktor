use core::any::type_name;
use er::*;
use js_sys::Array;
use wasm_bindgen::JsCast;

pub trait AktorHandOver: Transfer {}
impl<T: Transfer> AktorHandOver for T {}

pub trait Transfer: Sized + 'static {
    fn into_array(self) -> Array;
    fn from_array(handed: Array) -> Result<Self, HandOverErr>;
}
impl Transfer for () {
    fn into_array(self) -> Array {
        Array::new()
    }

    fn from_array(_: Array) -> Result<Self, HandOverErr> {
        Ok(())
    }
}

#[derive(Er)]
pub struct HandOverErr {
    pub slot: u32,
    pub expected: &'static str,
}

fn receive<T: JsCast>(handed: &Array, slot: u32) -> Result<T, HandOverErr> {
    match handed.get(slot).dyn_into() {
        Ok(value) => Ok(value),
        Err(_) => Err(HandOverErr::new(slot, type_name::<T>())),
    }
}

macro_rules! hand_over {
    ($($index:tt $item:ident),+) => {
        impl<$($item: JsCast + 'static),+> Transfer for ($($item,)+) {
            fn into_array(self) -> Array {
                let values = Array::new();
                $(values.push(self.$index.as_ref());)+
                values
            }

            fn from_array(handed: Array) -> Result<Self, HandOverErr> {
                Ok(($(receive::<$item>(&handed, $index)?,)+))
            }
        }
    };
}

hand_over!(0 A);
hand_over!(0 A, 1 B);
hand_over!(0 A, 1 B, 2 C);
hand_over!(0 A, 1 B, 2 C, 3 D);
hand_over!(0 A, 1 B, 2 C, 3 D, 4 E);
hand_over!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F);
hand_over!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G);
hand_over!(0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H);
