use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind, panic_any, resume_unwind};

fn line(action: impl FnOnce()) -> Option<u32> {
    let payload = catch(action).unwrap_err();
    panics_in(&payload)[0].at.as_ref().map(|at| at.line)
}

fn std_catch(action: impl FnOnce()) -> Payload {
    catch_unwind(AssertUnwindSafe(action)).unwrap_err()
}

fn one() -> u32 {
    std::hint::black_box(1)
}

struct OnDrop<F: FnMut()>(F);
impl<F: FnMut()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

#[test]
fn panic_line() {
    assert_eq!(line(|| panic!("boom")), Some(line!()));
    assert_eq!(line(|| panic_any(85)), Some(line!()));

    let second = line(|| {
        std_catch(|| panic!("boom {}", one()));
        panic!("boom {}", one())
    });
    assert_eq!(second, Some(line!() - 2));
}

#[test]
fn resumed_location() {
    let resumed = line(|| resume(catch(|| panic!("boom")).unwrap_err()));
    assert_eq!(resumed, Some(line!() - 1));

    let manual = line(|| resume_unwind(std_catch(|| panic!("boom {}", one()))));
    assert_eq!(manual, Some(line!() - 1));

    let payload = std_catch(|| resume(catch(|| panic!("boom")).unwrap_err()));
    assert!(payload.is::<&str>());
}

#[test]
fn while_unwinding() {
    let line = line(|| {
        let _inner = OnDrop(|| drop(std_catch(|| panic!("boom {}", one()))));
        panic!("boom {}", one())
    });
    assert_eq!(line, Some(line!() - 2));
}

#[test]
fn ambiguous_location() {
    let unrelated = line(|| {
        std_catch(|| panic!("boom"));
        resume_unwind(Box::new("other"))
    });
    assert_eq!(unrelated, None);

    let same_text = line(|| {
        std_catch(|| panic!("boom {}", one()));
        resume_unwind(Box::new(format!("boom {}", one())))
    });
    assert_eq!(same_text, None);

    let duplicate_literal = line(|| {
        let _inner = OnDrop(|| drop(std_catch(|| panic!("boom"))));
        panic!("boom")
    });
    assert_eq!(duplicate_literal, None);

    let earlier_panic = line(|| {
        assert!(catch(|| drop(std_catch(|| panic!("boom")))).is_ok());
        resume_unwind(Box::new("boom"))
    });
    assert_eq!(earlier_panic, None);
}
