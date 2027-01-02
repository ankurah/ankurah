mod support;
use ankurah_core_types::{BaseComponent, Property, Ref};
use ankurah_stream::{EntityAccess, Error, Limits, ReadEntity, Reader, SigningSchedule, StreamEntity, StreamId, Writer};
use futures::{executor::block_on, io::Cursor};
use support::*;

#[test]
fn additive_graph_preserves_cycles_shared_targets_and_typed_reads() {
    block_on(async {
        let stream = Writer::in_memory(&key(1));
        let artist = stream.insert_entry_point(Text("artist".into())).await.unwrap();
        let album = stream.insert((id(50), (Text("album".into()), Link((&artist).into())))).await.unwrap();
        artist.add_components((Label("artist".into()), Link((&album).into()), OptionalLink(None))).await.unwrap();
        let bytes = stream.finish().await.unwrap();
        assert!(matches!(artist.add_components(()).await, Err(Error::Closed)));
        let (graph, _) = Reader::new(Cursor::new(bytes)).read_all().await.unwrap();
        let entry = graph.entry_point().unwrap();
        let (Text(name), Label(label), Link(album), OptionalLink(absent)) = entry.get::<(Text, Label, Link, OptionalLink)>().unwrap();
        assert_eq!(name, "artist");
        assert_eq!(label, name);
        assert_eq!(entry.get::<Text>().unwrap().0, name);
        assert_eq!(entry.get_opt::<Flag>().unwrap(), None);
        assert_eq!(absent, None);
        let album = graph.resolve(&album).unwrap();
        assert_eq!(album.entity_id(), Some(id(50)));
        let (Text(name), Link(artist)) = album.get::<(Text, Link)>().unwrap();
        assert_eq!(name, "album");
        assert_eq!(graph.resolve(&artist).unwrap().identity(), entry.identity());
        assert_eq!(artist.into_value().unwrap(), Some(artist.target().into()));
        graph.require_final_signature(&key(1).verifying_key().to_bytes()).unwrap();
    });
}

#[test]
fn duplicate_components_and_second_entry_point_are_rejected_without_output() {
    block_on(async {
        let sink = Sink::new();
        let probe = sink.0.clone();
        let stream = Writer::signed(sink, &key(1), SigningSchedule::OnFinish);
        let entity = stream.insert_entry_point((id(50), Text("first".into()))).await.unwrap();
        let before = probe.lock().unwrap().bytes.clone();
        assert!(matches!(entity.add_components((Text("first".into()), Text("first".into()))).await, Err(Error::DuplicateComponent(_))));
        assert!(matches!(stream.insert_entry_point(()).await, Err(Error::Invalid(_))));
        assert_eq!(before, probe.lock().unwrap().bytes);
        entity.add_components(Label("first".into())).await.unwrap();
        stream.finish().await.unwrap();
    });
}

#[test]
fn shared_properties_use_the_last_supplied_value_and_keep_component_order() {
    block_on(async {
        let stream = Writer::in_memory(&key(1));
        let entry = stream.insert_entry_point((Label("first".into()), Text("second".into()))).await.unwrap();
        entry.add_components((Text("third".into()), Label("fourth".into()))).await.unwrap();
        let bytes = stream.finish().await.unwrap();
        let reader = Reader::new(bytes.as_slice());
        let mut events = reader.events();
        for (ids, winner) in [([id(2), id(1)], "second"), ([id(1), id(2)], "fourth")] {
            let Some(ankurah_stream::Event::Write { components, .. }) = events.next().await.unwrap() else { panic!("expected write") };
            assert_eq!(components.iter().map(|c| c.id).collect::<Vec<_>>(), ids);
            for component in components {
                assert_eq!(component.properties[&id(21)], ankurah_stream::Value::String(winner.into()));
            }
        }
        let (graph, _) = Reader::new(bytes.as_slice()).read_all().await.unwrap();
        let (Text(name), Label(label)) = graph.entry_point().unwrap().get::<(Text, Label)>().unwrap();
        assert_eq!((name.as_str(), label.as_str()), ("fourth", "fourth"));
    });
}

#[test]
fn an_omitted_field_does_not_overwrite_an_earlier_value() {
    block_on(async {
        let writer = Writer::new(Vec::new());
        writer.insert_entry_point((Durable(id(50)), OptionalTarget(None))).await.unwrap();
        let bytes = writer.finish().await.unwrap();
        let (graph, _) = Reader::unsigned(bytes.as_slice()).read_all().await.unwrap();
        let (Durable(entity), OptionalTarget(link)) = graph.entry_point().unwrap().get::<(Durable, OptionalTarget)>().unwrap();
        assert_eq!(entity, id(50));
        assert_eq!(link.unwrap().id().unwrap(), entity);
    });
}

#[test]
fn frame_limit_counts_every_copy_of_the_winning_value() {
    block_on(async {
        let sink = Sink::new();
        let probe = sink.0.clone();
        let writer = Writer::new(sink).with_limits(Limits { frame_bytes: 100, ..Default::default() }).unwrap();
        // Even with a short alias on the wire, a decoded event exposes both copies.
        let result = writer.insert((Text("a".into()), Label("z".repeat(42)))).await;
        assert!(matches!(result, Err(Error::Limit("frame bytes"))));
        assert!(probe.lock().unwrap().bytes.is_empty());
        writer.insert((Label("z".repeat(100)), Text("a".into()))).await.unwrap();
        writer.finish().await.unwrap();
    });
}

#[test]
fn shared_fields_must_have_compatible_types_before_output() {
    block_on(async {
        let sink = Sink::new();
        let probe = sink.0.clone();
        let stream = Writer::new(sink);
        assert!(matches!(stream.insert((Text("a".into()), WrongKind(true))).await, Err(Error::ConflictingProperty(_))));
        assert!(probe.lock().unwrap().bytes.is_empty());
        stream.insert(Text("valid".into())).await.unwrap();
        stream.finish().await.unwrap();
    });
}

#[test]
fn local_refs_do_not_cross_streams_but_identified_refs_do() {
    block_on(async {
        let first = Writer::in_memory(&key(1));
        let anonymous = first.insert_entry_point(Text("first".into())).await.unwrap();
        let durable = first.insert((id(99), Text("durable".into()))).await.unwrap();
        let second = Writer::in_memory(&key(2));
        assert!(matches!(second.insert_entry_point(Link((&anonymous).into())).await, Err(Error::ForeignReference)));
        second.insert_entry_point((Link((&durable).into()), Durable(id(99)))).await.unwrap();
        let second = second.finish().await.unwrap();
        let (graph, _) = Reader::new(Cursor::new(second)).read_all().await.unwrap();
        let (Link(reference),) = graph.entry_point().unwrap().get::<(Link,)>().unwrap();
        assert_eq!(reference.id().unwrap(), id(99));
        assert!(matches!(graph.resolve(&reference), Err(Error::MissingEntity)));
        first.finish().await.unwrap();
    });
}

#[test]
fn decoding_allocates_fresh_anonymous_scope() {
    block_on(async {
        let stream = Writer::in_memory(&key(1));
        stream.insert_entry_point(Text("entry".into())).await.unwrap();
        let bytes = stream.finish().await.unwrap();
        let (a, _) = Reader::new(Cursor::new(bytes.clone())).read_all().await.unwrap();
        let (b, _) = Reader::new(Cursor::new(bytes)).read_all().await.unwrap();
        assert_eq!(a.stream_id(), None);
        let a_ref: Ref<Text> = a.entry_point().unwrap().identity().reference();
        assert!(a.resolve(&a_ref).is_ok());
        assert!(b.resolve(&a_ref).is_err());
    });
}

#[test]
fn stream_slots_resolve_across_reads_but_never_as_entity_ids() {
    use ankurah_core_types::RefTarget;

    fn text_ref(entity: &StreamEntity<impl EntityAccess>) -> Ref<Text> { entity.r() }

    block_on(async {
        let stream = Writer::in_memory(&key(1));
        let stream_id = StreamId::random();
        stream.set_id(stream_id).await.unwrap();
        let artist = stream.insert(Text("artist".into())).await.unwrap();
        let reference = text_ref(&artist);
        assert_eq!(reference.target(), RefTarget::IdentifiedStream { id: stream_id, index: 0 });
        assert!(reference.id().is_err());
        assert_eq!(reference.into_value().unwrap(), Some(ankurah_stream::Value::StreamRef { id: stream_id, index: 0 }));
        let text = serde_json::to_string(&reference).unwrap();
        assert_eq!(serde_json::from_str::<Ref<Text>>(&text).unwrap(), reference);

        let album = stream.insert_entry_point((id(50), Link(reference))).await.unwrap();
        artist.add_components((Link((&album).into()),)).await.unwrap();
        let bytes = stream.finish().await.unwrap();
        let (a, _) = Reader::new(bytes.as_slice()).read_all().await.unwrap();
        let (b, _) = Reader::new(bytes.as_slice()).read_all().await.unwrap();
        assert_eq!(a.stream_id(), Some(stream_id));
        let (Link(decoded),) = a.entry_point().unwrap().get::<(Link,)>().unwrap();
        assert_eq!(decoded, reference);
        let received = b.resolve(&decoded).unwrap();
        assert_eq!(received.identity(), artist.identity());
        assert_eq!(text_ref(&received), reference);
        assert_eq!(Ref::<Text>::from(&received), reference);
        assert_eq!(a.entry_point().unwrap().identity(), album.identity());
        let (Text(name), Link(back)) = received.get::<(Text, Link)>().unwrap();
        assert_eq!(name, "artist");
        assert_eq!(back.target(), RefTarget::Entity(id(50)));

        let other = Writer::in_memory(&key(1));
        other.set_id(StreamId::random()).await.unwrap();
        other.insert_entry_point(()).await.unwrap();
        assert!(matches!(other.insert(Link(decoded)).await, Err(Error::ForeignReference)));
        let bytes = other.finish().await.unwrap();
        let (c, _) = Reader::new(bytes.as_slice()).read_all().await.unwrap();
        assert!(matches!(c.resolve(&decoded), Err(Error::ForeignReference)));
    });
}

#[test]
fn must_understand_and_missing_components_are_enforced() {
    block_on(async {
        let stream = Writer::in_memory(&key(1));
        stream.insert_entry_point((Text("entry".into()), Flag(true))).await.unwrap();
        let bytes = stream.finish().await.unwrap();
        let (graph, _) = Reader::new(Cursor::new(bytes)).read_all().await.unwrap();
        let entity = graph.entry_point().unwrap();
        assert!(matches!(entity.get::<(Text,)>(), Err(Error::NotUnderstood(_))));
        assert_eq!(entity.get::<(Text, Flag)>().unwrap().1, Flag(true));
        assert!(matches!(entity.get::<(Text, Flag, Label)>(), Err(Error::MissingComponent(_))));
        assert_eq!(entity.with_entity(|entity| entity.components().count()), 2);
    });
}

#[test]
fn overwriting_a_float_preserves_the_winners_exact_bits() {
    block_on(async {
        for winner in [0.0, -0.0, f64::from_bits(0x7ff8_0000_0000_0012)] {
            let stream = Writer::in_memory(&key(1));
            let entry = stream.insert_entry_point(Float(1.0)).await.unwrap();
            entry.add_components((OtherFloat(-winner), Float(winner))).await.unwrap();
            let bytes = stream.finish().await.unwrap();
            let (graph, _) = Reader::new(bytes.as_slice()).read_all().await.unwrap();
            let (Float(a), OtherFloat(b)) = graph.entry_point().unwrap().get::<(Float, OtherFloat)>().unwrap();
            assert_eq!(a.to_bits(), winner.to_bits());
            assert_eq!(b.to_bits(), winner.to_bits());
        }
    });
}

#[test]
fn sink_is_returned_for_the_next_stream_and_reader_stops_at_boundary() {
    block_on(async {
        let first = Writer::in_memory(&key(1));
        first.insert_entry_point(Text("one".into())).await.unwrap();
        let bytes = first.finish().await.unwrap();
        let boundary = bytes.len();
        let second = Writer::signed(bytes, &key(2), SigningSchedule::OnFinish);
        second.insert_entry_point(Text("two".into())).await.unwrap();
        let bytes = second.finish().await.unwrap();
        let (one, source) = Reader::new(Cursor::new(bytes)).read_all().await.unwrap();
        assert_eq!(source.position(), boundary as u64);
        let (two, _) = Reader::new(source).read_all().await.unwrap();
        assert_eq!(one.entry_point().unwrap().get::<(Text,)>().unwrap().0 .0, "one");
        assert_eq!(two.entry_point().unwrap().get::<(Text,)>().unwrap().0 .0, "two");
    });
}

#[test]
fn system_components_have_no_stream_entity_id() {
    block_on(async {
        struct Unbound;
        impl BaseComponent for Unbound {
            fn descriptor() -> &'static ankurah_core_types::ComponentStructDescriptor {
                static D: std::sync::OnceLock<ankurah_core_types::ComponentStructDescriptor> = std::sync::OnceLock::new();
                D.get_or_init(|| {
                    let mut d = descriptor("unbound", 11, 12, "string", false, true);
                    d.definition = ankurah_core_types::ComponentDefinition::System(ankurah_core_types::SystemComponent::Model);
                    d
                })
            }
            fn write_properties(&self, _: &mut dyn ankurah_core_types::PropertyWriter) -> Result<(), ankurah_core_types::PropertyError> {
                Ok(())
            }
            fn read_properties(_: &dyn ankurah_core_types::PropertyReader) -> Result<Self, ankurah_core_types::PropertyError> { Ok(Self) }
        }
        let stream = Writer::in_memory(&key(1));
        assert!(matches!(stream.insert_entry_point((Unbound,)).await, Err(Error::Unbound(_))));
    });
}

#[test]
fn entry_point_can_be_set_once_on_an_existing_local_handle() {
    block_on(async {
        let stream = Writer::in_memory(&key(1));
        let handle = stream.insert(Text("chosen".into())).await.unwrap();
        let foreign = Writer::in_memory(&key(1));
        let foreign_handle = foreign.insert(()).await.unwrap();
        assert!(matches!(stream.set_entry_point(&foreign_handle).await, Err(Error::ForeignReference)));
        stream.set_entry_point(&handle).await.unwrap();
        assert!(matches!(stream.set_entry_point(&handle).await, Err(Error::Invalid(_))));
        let bytes = stream.finish().await.unwrap();
        let (graph, _) = Reader::new(Cursor::new(bytes)).read_all().await.unwrap();
        assert_eq!(graph.entry_point().unwrap().get::<(Text,)>().unwrap().0 .0, "chosen");
    });
}

#[test]
fn durable_ids_do_not_allocate_anonymous_slots() {
    block_on(async {
        use ankurah_core_types::RefTarget;
        let stream = Writer::in_memory(&key(1));
        let anonymous = stream.insert_entry_point(()).await.unwrap();
        stream.insert((id(99), Text("identified".into()))).await.unwrap();
        let reference: Ref<Text> = (&anonymous).into();
        let RefTarget::Local { scope, .. } = reference.target() else { unreachable!() };
        let forged = Ref::from_target(RefTarget::Local { scope, index: 1 });
        assert!(matches!(stream.insert(Link(forged)).await, Err(Error::MissingEntity)));
        stream.finish().await.unwrap();
    });
}

#[test]
fn read_all_continues_from_the_current_event_cursor() {
    block_on(async {
        let stream = Writer::in_memory(&key(1));
        stream.insert(Text("non-root first".into())).await.unwrap();
        stream.insert_entry_point(Text("root".into())).await.unwrap();
        let bytes = stream.finish().await.unwrap();
        let reader = Reader::new(Cursor::new(bytes));
        reader.events().next().await.unwrap().unwrap();
        let (graph, _) = reader.read_all().await.unwrap();
        assert_eq!(graph.entities().count(), 2);
        assert_eq!(graph.entry_point().unwrap().get::<Text>().unwrap().0, "root");
    });
}

#[test]
fn generic_debug_output_never_exposes_property_content() {
    block_on(async {
        async fn debug(value: &str) -> (String, String, String) {
            let stream = Writer::in_memory(&key(1));
            stream.insert_entry_point(Text(value.into())).await.unwrap();
            let bytes = stream.finish().await.unwrap();
            let reader = Reader::new(Cursor::new(bytes.clone()));
            let event = format!("{:?}", reader.events().next().await.unwrap().unwrap());
            let (graph, _) = Reader::new(Cursor::new(bytes)).read_all().await.unwrap();
            (event, format!("{:?}", graph.entry_point().unwrap()), format!("{graph:?}"))
        }
        let first = debug("secret credential one").await;
        let second = debug("secret credential two").await;
        assert_eq!(first, second);
        assert!(!first.0.contains("secret"));
        assert!(!first.1.contains("secret"));
        assert!(!first.2.contains("secret"));
    });
}

#[tokio::test]
async fn decoder_rejects_conflicting_values_in_one_write_before_publication() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&key(1));
    writer.insert_entry_point((Text("same".into()), Label("same".into()))).await?;
    let mut bytes = writer.finish().await?;
    let write = frames(&bytes).into_iter().find(|r| bytes[r.start] == 2).unwrap();
    assert_eq!(bytes[write.end - 1], 0); // shared property marker
    bytes.splice(write.end - 1..write.end, [2, 5, b'X']);
    let len = (write.len() - 5 + 2) as u32;
    bytes[write.start + 1..write.start + 5].copy_from_slice(&len.to_be_bytes());
    let reader = Reader::new(bytes.as_slice());
    assert!(matches!(reader.events().next().await, Err(Error::ConflictingProperty(_))));
    Ok(())
}

#[tokio::test]
async fn repeated_writes_consume_both_occurrence_budgets() -> Result<(), Box<dyn std::error::Error>> {
    for limits in [Limits { components: 2, ..Limits::default() }, Limits { properties: 2, ..Limits::default() }] {
        let writer = Writer::in_memory(&key(1)).with_limits(limits)?;
        let entry = writer.insert_entry_point(Text("one".into())).await?;
        entry.add_components(Text("two".into())).await?;
        assert!(matches!(entry.add_components(Text("three".into())).await, Err(Error::Limit(_))));
        let bytes = writer.finish().await?;
        let (graph, _) = Reader::new(bytes.as_slice()).with_limits(limits)?.read_all().await?;
        let (Text(value),) = graph.entry_point()?.get::<(Text,)>()?;
        assert_eq!(value, "two");
        let stricter = Limits { components: limits.components - 1, properties: limits.properties - 1, ..limits };
        let reader = Reader::new(bytes.as_slice()).with_limits(stricter)?;
        reader.events().next().await?;
        assert!(matches!(reader.events().next().await, Err(Error::Limit(_))));
    }
    Ok(())
}

#[tokio::test]
async fn ids_and_typed_references_share_one_value() -> Result<(), Box<dyn std::error::Error>> {
    use ankurah_core_types::Value;
    let writer = Writer::in_memory(&key(1));
    writer.insert(Durable(id(90))).await?;
    let entry = writer.insert_entry_point(Link(Ref::new(id(91)))).await?;
    entry.add_components(OptionalLink(Some(Ref::new(id(92))))).await?;
    writer.insert((id(91), Text("included".into()))).await?;
    let bytes = writer.finish().await?;
    let (graph, _) = Reader::new(bytes.as_slice()).read_all().await?;
    assert_eq!(graph.entry_point()?.get::<OptionalLink>()?.0.unwrap().id()?, id(92));
    assert_eq!(graph.entities().next().unwrap().with_entity(|entity| entity.properties()[&id(23)].clone()), Value::Ref(id(90)));
    assert_eq!(graph.entry_point()?.with_entity(|entity| entity.properties()[&id(23)].clone()), Value::Ref(id(91)));
    Ok(())
}

#[tokio::test]
async fn reservations_are_scoped_and_every_write_counts_toward_limits() -> Result<(), Box<dyn std::error::Error>> {
    let writer = Writer::in_memory(&key(1)).with_limits(Limits { entities: 1, ..Limits::default() })?;
    let other = Writer::in_memory(&key(2));
    let slot = writer.reserve().await?;
    let unused = other.reserve().await?;
    assert!(matches!(writer.reserve().await, Err(Error::Limit("entities"))));
    assert!(matches!(writer.fill(unused, ()).await, Err(Error::ForeignReference)));
    writer.fill(slot, Text("only".into())).await?;
    assert!(matches!(writer.fill(slot, ()).await, Err(Error::Limit("entities"))));
    let bytes = writer.finish().await?;
    let (graph, _) = Reader::new(bytes.as_slice()).read_all().await?;
    assert_eq!(graph.entities().count(), 1);
    other.insert_entry_point(Link(unused.r())).await?;
    let bytes = other.finish().await?;
    let (partial, _) = Reader::new(bytes.as_slice()).read_all().await?;
    assert!(matches!(partial.resolve(&partial.entry_point()?.get::<Link>()?.0), Err(Error::MissingEntity)));
    Ok(())
}
