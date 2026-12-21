use super::*;
use er::*;
use std::rc::Rc;

#[aktor(latest)]
async fn local_value(state: &Rc<u32>, value: Rc<u32>) -> Rc<u32> {
    Rc::new(**state + *value)
}

#[aktor]
async fn generic_local<T: 'static>(_: &(), value: T) -> T {
    value
}

#[aktor]
async fn opaque_local_value(state: &Rc<u32>) -> impl std::ops::Deref<Target = u32> {
    state.clone()
}

#[tokio::test]
async fn local_results() -> ErTest {
    let value = Rc::new(85);

    assert_eq!(*local_value(&value, Rc::new(5)).await, 90);
    assert_eq!(*opaque_local_value(&value).await, 85);
    assert!(Rc::ptr_eq(&generic_local(&(), value.clone()).await, &value));

    #[cfg(feature = "local")]
    {
        let executor = tokio::task::LocalSet::new();
        executor
            .run_until(async {
                let app = aktor_main(AktorMainSetup {
                    start: async |app| {
                        app.start(
                            AktorNew {
                                name: "local results".into(),
                                kind: AktorKind::TokioLocal {
                                    executor: &executor,
                                },
                                start: AktorStart::Ready(async move || value),
                                end: (),
                            },
                            (),
                        )
                        .await
                    },
                    on_close: |_| {},
                    grace: aktor::AktorGrace {
                        duration: std::time::Duration::from_secs(1),
                        process: aktor::AktorProcess::KeepRunning,
                    },
                })
                .await
                .er_test()?;
                assert_eq!(*local_value(&*app, Rc::new(5)).await, 90);
                assert_eq!(*opaque_local_value(&*app).await, 85);

                let (sender, mut results) = local_value::latest(&*app);

                sender.send(Rc::new(10));
                assert_eq!(*results.next().await.unwrap(), 95);
                drop(sender);
                drop(results);
                app.close_now().await.into_result().er_test()
            })
            .await?;
    }

    Ok(())
}

#[aktor]
async fn indices(state: &usize) -> impl Iterator<Item = usize> + Send {
    0..*state
}

#[aktor]
async fn fallible(state: &usize) -> Result<impl Iterator<Item = usize> + Send, ()> {
    Ok(0..*state)
}

#[aktor]
async fn supplied<T>(
    _: &usize,
    values: impl IntoIterator<Item = T>,
) -> impl Iterator<Item = T> + Send
where
    T: Send + 'static,
{
    values.into_iter().collect::<Vec<_>>().into_iter()
}

#[aktor]
async fn precise<'a>(state: &'a usize) -> impl Iterator<Item = usize> + Send + use<> {
    0..*state
}

#[aktor]
#[track_caller]
async fn precise_borrowed(
    _: &usize,
    text: impl AsRef<str>,
) -> impl Iterator<Item = usize> + Send + use<> {
    0..text.as_ref().len()
}

#[aktor]
async fn precise_input<T>(
    _: &usize,
    text: impl AsRef<str>,
) -> impl Iterator<Item = usize> + Send + use<T> {
    0..text.as_ref().len() + core::mem::size_of::<T>()
}

#[aktor]
async fn named<'a>(state: &'a usize) -> impl Iterator<Item = usize> + Send {
    let count: &'a usize = state;
    0..*count
}

#[tokio::test]
async fn direct_output() -> ErTest {
    let items = {
        let values = [1, 2];
        supplied(&values.len(), values.iter().copied()).await
    };

    assert!(items.eq([1, 2]));
    let items = {
        let text = String::from("hi");
        precise_borrowed(&0, text.as_str()).await
    };
    assert!(items.eq([0, 1]));

    let items = {
        let text = String::from("hi");
        precise_input::<u8, _, _, _>(&0, text.as_str()).await
    };
    assert!(items.eq([0, 1, 2]));

    Ok(())
}

#[tokio::test]
async fn replies() -> ErTest {
    let task = tokio::spawn(async {
        let state = 3;
        indices(&state).await.collect::<Vec<_>>()
    });

    assert_eq!(task.await.er_test()?, [0, 1, 2]);

    let nested_owned = {
        let names = [String::from("Haandboldfuglen")];
        lengths(&0, &names).await
    };

    assert_eq!(nested_owned.collect::<Vec<_>>(), [15]);

    let (handle, app) = thread_actor(3usize);
    let plain = indices(&handle).push();
    let nested = fallible(&handle).push();
    let generic = supplied(&handle, vec!["a", "b"]).push();
    let captured = precise(&handle).push();
    let named = named(&handle).push();
    let nested_inputs = lengths(&handle, vec![String::from("Haandboldfuglen")]).push();

    drop(handle);

    assert_eq!(
        tokio::spawn(async move { plain.await.collect::<Vec<_>>() })
            .await
            .er_test()?,
        [0, 1, 2]
    );

    assert_eq!(
        tokio::spawn(async move { nested.await.unwrap().collect::<Vec<_>>() })
            .await
            .er_test()?,
        [0, 1, 2]
    );

    assert_eq!(
        tokio::spawn(async move { generic.await.collect::<Vec<_>>() })
            .await
            .er_test()?,
        ["a", "b"]
    );

    assert_eq!(
        tokio::spawn(async move { captured.await.collect::<Vec<_>>() })
            .await
            .er_test()?,
        [0, 1, 2]
    );

    assert_eq!(nested_inputs.await.collect::<Vec<_>>(), [15]);
    assert_eq!(named.await.collect::<Vec<_>>(), [0, 1, 2]);

    app.close_now().await.into_result().er_test()?;

    Ok(())
}

#[aktor]
async fn lengths(
    _: &usize,
    names: impl IntoIterator<Item = impl AsRef<str>>,
) -> impl Iterator<Item = usize> + Send {
    names
        .into_iter()
        .map(|name| name.as_ref().len())
        .collect::<Vec<_>>()
        .into_iter()
}

#[tokio::test]
async fn runner_calls() -> ErTest {
    use core::time::Duration;

    let (_, app) = start(async |_| {});
    let runner = aktor_runner(
        &app,
        AktorRunnerSetup {
            start: async |runner| {
                runner
                    .start(
                        AktorNew {
                            name: "indices".into(),
                            kind: AktorKind::TokioThread(AktorStuck::Kill),
                            start: AktorStart::Ready(async || 3usize),
                            end: (),
                        },
                        (),
                    )
                    .await
            },
            grace: Duration::from_secs(1),
            on_close: |_| {},
        },
    )
    .await
    .er_test()?;

    #[aktor]
    async fn overwrite<T: Into<usize>>(
        state: &mut usize,
        value: T,
        release: tokio::sync::oneshot::Receiver<()>,
    ) -> usize {
        release.await.unwrap();
        *state = value.into();
        *state
    }

    let (release, wait) = tokio::sync::oneshot::channel();
    let mut reply = overwrite(&runner, 9u8, wait).push();
    assert!(
        tokio::time::timeout(Duration::ZERO, &mut reply)
            .await
            .is_err()
    );
    release.send(()).unwrap();
    assert_eq!(reply.await.er_test()?, 9);

    let handle = (*runner).clone();
    let output = indices(&runner).await.er_test()?;
    assert_eq!(output.count(), 9);

    let closed = runner.wait_until_closed();
    drop(runner);
    closed.await.into_result().er_test()?;
    assert!(matches!(indices(&handle).await, Err(AktorRunnerEnded)));

    app.close_now().await.into_result().er_test()?;
    Ok(())
}
