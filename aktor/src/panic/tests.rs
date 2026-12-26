use super::*;
use std::panic::{AssertUnwindSafe, catch_unwind, panic_any, resume_unwind};

fn line(action: impl FnOnce()) -> Option<u32> {
    let payload = catch(action).unwrap_err();
    panics_in(&payload)[0].at.as_ref().map(|at| at.line)
}

fn theirs(action: impl FnOnce()) -> Payload {
    catch_unwind(AssertUnwindSafe(action)).unwrap_err()
}

/// The compiler would put a plain number in the text itself, and then the payload is a literal.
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
fn own_line() {
    assert_eq!(line(|| panic!("boom")), Some(line!()));
    assert_eq!(line(|| panic_any(85)), Some(line!()));

    let after_theirs = line(|| {
        theirs(|| panic!("boom {}", one()));
        panic!("boom {}", one())
    });
    assert_eq!(after_theirs, Some(line!() - 2));
}

#[test]
fn line_goes_on() {
    let twice = line(|| resume(catch(|| panic!("boom")).unwrap_err()));
    assert_eq!(twice, Some(line!() - 1));

    let by_the_user = line(|| resume_unwind(theirs(|| panic!("boom {}", one()))));
    assert_eq!(by_the_user, Some(line!() - 1));

    let back = theirs(|| resume(catch(|| panic!("boom")).unwrap_err()));
    assert!(back.is::<&str>());
}

#[test]
fn while_unwinding() {
    let line = line(|| {
        let _inner = OnDrop(|| drop(theirs(|| panic!("boom {}", one()))));
        panic!("boom {}", one())
    });
    assert_eq!(line, Some(line!() - 2));
}

#[test]
fn never_somebody_elses() {
    let never_heard = line(|| {
        theirs(|| panic!("boom"));
        resume_unwind(Box::new("other"))
    });
    assert_eq!(never_heard, None);

    let same_words = line(|| {
        theirs(|| panic!("boom {}", one()));
        resume_unwind(Box::new(format!("boom {}", one())))
    });
    assert_eq!(same_words, None);

    let either = line(|| {
        let _inner = OnDrop(|| drop(theirs(|| panic!("boom"))));
        panic!("boom")
    });
    assert_eq!(either, None);

    let before = line(|| {
        assert!(catch(|| drop(theirs(|| panic!("boom")))).is_ok());
        resume_unwind(Box::new("boom"))
    });
    assert_eq!(before, None);
}
