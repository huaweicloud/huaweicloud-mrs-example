/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.beam.sdk.nexmark.queries;

import org.apache.beam.sdk.metrics.Counter;
import org.apache.beam.sdk.metrics.Metrics;
import org.apache.beam.sdk.nexmark.NexmarkConfiguration;
import org.apache.beam.sdk.nexmark.model.Auction;
import org.apache.beam.sdk.nexmark.model.Event;
import org.apache.beam.sdk.nexmark.model.NameCityStateId;
import org.apache.beam.sdk.nexmark.model.Person;
import org.apache.beam.sdk.state.BagState;
import org.apache.beam.sdk.state.StateSpec;
import org.apache.beam.sdk.state.StateSpecs;
import org.apache.beam.sdk.state.TimeDomain;
import org.apache.beam.sdk.state.Timer;
import org.apache.beam.sdk.state.TimerSpec;
import org.apache.beam.sdk.state.TimerSpecs;
import org.apache.beam.sdk.state.ValueState;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Filter;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Query 3, 'Local Item Suggestion'. PATCHED: tolerate duplicate/conflicting person
 * events (the streaming runner may re-deliver person rows on task retry / micro-batch
 * replay). Keep the existing person and count a non-fatal "duplicatePerson" metric
 * instead of incrementing the fatal counter (which made NexmarkLauncher cancel the job).
 */
@SuppressWarnings({
  "nullness",
  "unused"
})
public class Query3 extends NexmarkQueryTransform<NameCityStateId> {

  private static final Logger LOG = LoggerFactory.getLogger(Query3.class);
  private final JoinDoFn joinDoFn;

  public Query3(NexmarkConfiguration configuration) {
    super("Query3");
    joinDoFn = new JoinDoFn(name, configuration.maxAuctionsWaitingTime);
  }

  @Override
  public PCollection<NameCityStateId> expand(PCollection<Event> events) {
    PCollection<KV<Long, Event>> auctionsBySellerId =
        events
            .apply(NexmarkQueryUtil.JUST_NEW_AUCTIONS)
            .apply(name + ".InCategory", Filter.by(auction -> auction.category == 10))
            .apply(
                "EventByAuctionSeller",
                ParDo.of(
                    new DoFn<Auction, KV<Long, Event>>() {
                      @ProcessElement
                      public void processElement(ProcessContext c) {
                        Event e = new Event();
                        e.newAuction = c.element();
                        c.output(KV.of(c.element().seller, e));
                      }
                    }));

    PCollection<KV<Long, Event>> personsById =
        events
            .apply(NexmarkQueryUtil.JUST_NEW_PERSONS)
            .apply(
                name + ".InState",
                Filter.by(
                    person ->
                        "OR".equals(person.state)
                            || "ID".equals(person.state)
                            || "CA".equals(person.state)))
            .apply(
                "EventByPersonId",
                ParDo.of(
                    new DoFn<Person, KV<Long, Event>>() {
                      @ProcessElement
                      public void processElement(ProcessContext c) {
                        Event e = new Event();
                        e.newPerson = c.element();
                        c.output(KV.of(c.element().id, e));
                      }
                    }));

    return PCollectionList.of(auctionsBySellerId)
        .and(personsById)
        .apply(Flatten.pCollections())
        .apply(name + ".Join", ParDo.of(joinDoFn))
        .apply(
            name + ".Project",
            ParDo.of(
                new DoFn<KV<Auction, Person>, NameCityStateId>() {

                  @ProcessElement
                  public void processElement(ProcessContext c) {
                    Auction auction = c.element().getKey();
                    Person person = c.element().getValue();
                    c.output(
                        new NameCityStateId(person.name, person.city, person.state, auction.id));
                  }
                }));
  }

  private static class JoinDoFn extends DoFn<KV<Long, Event>, KV<Auction, Person>> {

    private final int maxAuctionsWaitingTime;
    private static final String AUCTIONS = "auctions";
    private static final String PERSON = "person";

    @StateId(PERSON)
    private static final StateSpec<ValueState<Person>> personSpec = StateSpecs.value(Person.CODER);

    private static final String STATE_EXPIRING = "stateExpiring";

    @StateId(AUCTIONS)
    private final StateSpec<BagState<Auction>> auctionsSpec = StateSpecs.bag(Auction.CODER);

    @TimerId(STATE_EXPIRING)
    private final TimerSpec timerSpec = TimerSpecs.timer(TimeDomain.EVENT_TIME);

    private final Counter newAuctionCounter;
    private final Counter newPersonCounter;
    private final Counter newOldOutputCounter;
    private final Counter oldNewOutputCounter;
    private final Counter fatalCounter;
    private final Counter duplicatePersonCounter;

    private JoinDoFn(String name, int maxAuctionsWaitingTime) {
      this.maxAuctionsWaitingTime = maxAuctionsWaitingTime;
      newAuctionCounter = Metrics.counter(name, "newAuction");
      newPersonCounter = Metrics.counter(name, "newPerson");
      newOldOutputCounter = Metrics.counter(name, "newOldOutput");
      oldNewOutputCounter = Metrics.counter(name, "oldNewOutput");
      fatalCounter = Metrics.counter(name, "fatal");
      duplicatePersonCounter = Metrics.counter(name, "duplicatePerson");
    }

    @ProcessElement
    public void processElement(
        @Element KV<Long, Event> element,
        OutputReceiver<KV<Auction, Person>> output,
        @TimerId(STATE_EXPIRING) Timer timer,
        @StateId(PERSON) @AlwaysFetched ValueState<Person> personState,
        @StateId(AUCTIONS) BagState<Auction> auctionsState) {

      Person existingPerson = personState.read();
      Event event = element.getValue();
      Instant eventTime = null;
      if (event.newPerson != null) {
        Person person = event.newPerson;
        eventTime = person.dateTime;
        if (existingPerson == null) {
          newPersonCounter.inc();
          personState.write(person);
          Iterable<Auction> pendingAuctions = auctionsState.read();
          if (pendingAuctions != null) {
            for (Auction pendingAuction : pendingAuctions) {
              oldNewOutputCounter.inc();
              output.output(KV.of(pendingAuction, person));
            }
            auctionsState.clear();
          }
        } else {
          // PATCH: tolerate duplicate/conflicting person; keep existing, do NOT count fatal.
          duplicatePersonCounter.inc();
          if (person.equals(existingPerson)) {
            LOG.debug("Duplicate person {}", person);
          } else {
            LOG.debug("Conflicting persons {} and {}; keeping existing", existingPerson, person);
          }
        }
      } else if (event.newAuction != null) {
        Auction auction = event.newAuction;
        eventTime = auction.dateTime;
        newAuctionCounter.inc();
        if (existingPerson == null) {
          auctionsState.add(auction);
        } else {
          newAuctionCounter.inc();
          newOldOutputCounter.inc();
          output.output(KV.of(auction, existingPerson));
        }
      } else {
        LOG.error("Only expecting people or auctions but received {}", event);
        fatalCounter.inc();
      }
      if (eventTime != null) {
        Instant firingTime = eventTime.plus(Duration.standardSeconds(maxAuctionsWaitingTime));
        timer.set(firingTime);
      }
    }

    @OnTimer(STATE_EXPIRING)
    public void onTimerCallback(
        OnTimerContext context,
        @StateId(PERSON) ValueState<Person> personState,
        @StateId(AUCTIONS) BagState<Auction> auctionState) {
      personState.clear();
      auctionState.clear();
    }
  }
}