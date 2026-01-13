package org.apache.james.jmap.method

import jakarta.inject.Singleton
import org.apache.james.jmap.core.AccountId
import org.apache.james.jmap.model.{Calendar, CalendarEvent, CalendarEventId, CalendarId, Participant}
import org.apache.james.mailbox.MailboxSession
import play.api.libs.json.JsObject
import reactor.core.scala.publisher.SMono

import java.util.UUID
import scala.collection.mutable

@Singleton
class StaticCalendarRepository extends CalendarRepository {

  // ✅ NEW: Mutable calendar storage (was immutable List before)
  private val calendars = mutable.Map[String, Calendar](
    "cal-001" -> Calendar(
      id = CalendarId("cal-001"),
      name = Some("My Calendar"),
      description = Some("Default calendar"),
      color = Some("#0066CC")
    )
  )

  // Mutable event storage (in-memory)
  private val events = mutable.Map[String, CalendarEvent](
    "evt-001" -> CalendarEvent(
      id = CalendarEventId("evt-001"),
      calendarId = CalendarId("cal-001"),
      title = Some("Team Meeting"),
      description = Some("Weekly team sync"),
      location = Some("Conference Room A"),
      organizerEmail = "organizer@example.com",
      participants = List(
        Participant("alice@example.com", Some("Alice"), "attendee", "accepted"),
        Participant("bob@example.com", Some("Bob"), "attendee", "tentative")
      ),
      startTime = Some("2025-01-20T10:00:00Z"),
      endTime = Some("2025-01-20T11:00:00Z")
    ),
    "evt-002" -> CalendarEvent(
      id = CalendarEventId("evt-002"),
      calendarId = CalendarId("cal-001"),
      title = Some("Project Review"),
      description = Some("Q4 project review"),
      location = Some("Conference Room B"),
      organizerEmail = "organizer@example.com",
      participants = List(
        Participant("charlie@example.com", Some("Charlie"), "attendee", "needs-action")
      ),
      startTime = Some("2025-01-21T14:00:00Z"),
      endTime = Some("2025-01-21T15:30:00Z")
    ),
    "evt-003" -> CalendarEvent(
      id = CalendarEventId("evt-003"),
      calendarId = CalendarId("cal-001"),
      title = Some("Client Call"),
      description = Some("Discuss requirements"),
      location = Some("Zoom"),
      organizerEmail = "organizer@example.com",
      participants = List.empty,
      startTime = Some("2025-01-22T09:00:00Z"),
      endTime = Some("2025-01-22T10:00:00Z")
    )
  )

  // ===================================
  // ASYNC METHODS (Get/Query)
  // ===================================

  override def getCalendars(accountId: AccountId, ids: Option[List[CalendarId]]): SMono[List[Calendar]] = {
    SMono.just(
      ids match {
        case Some(requestedIds) =>
          requestedIds.flatMap(id => calendars.get(id.value))
        case None =>
          calendars.values.toList
      }
    )
  }

  override def getEvents(accountId: AccountId, ids: Option[List[CalendarEventId]]): SMono[List[CalendarEvent]] = {
    SMono.just(
      ids match {
        case Some(requestedIds) =>
          requestedIds.flatMap(id => events.get(id.value))
        case None =>
          events.values.toList
      }
    )
  }

  override def queryEvents(accountId: AccountId, filter: Option[String]): SMono[List[CalendarEventId]] = {
    SMono.just(events.keys.map(id => CalendarEventId(id)).toList)
  }

  // ===================================
  // SYNC METHODS - EVENTS
  // ===================================

  override def createEventSync(accountId: AccountId, event: CalendarEvent, session: MailboxSession): CalendarEvent = {
    val eventId = "evt-" + UUID.randomUUID().toString.take(8)
    val userEmail = session.getUser.asString()

    val newEvent = event.copy(
      id = CalendarEventId(eventId),
      organizerEmail = userEmail
    )

    events.put(eventId, newEvent)
    newEvent
  }

  override def updateEventSync(accountId: AccountId, eventId: CalendarEventId, patch: JsObject): CalendarEvent = {
    val existing = events.getOrElse(
      eventId.value,
      throw new RuntimeException(s"Event not found: ${eventId.value}")
    )

    val updated = existing.copy(
      title = (patch \ "title").asOpt[String].orElse(existing.title),
      description = (patch \ "description").asOpt[String].orElse(existing.description),
      location = (patch \ "location").asOpt[String].orElse(existing.location),
      participants = (patch \ "participants").asOpt[List[Participant]].getOrElse(existing.participants),
      startTime = (patch \ "startTime").asOpt[String].orElse(existing.startTime),
      endTime = (patch \ "endTime").asOpt[String].orElse(existing.endTime)
    )

    events.put(eventId.value, updated)
    updated
  }

  override def deleteEventSync(accountId: AccountId, eventId: CalendarEventId): Unit = {
    events.remove(eventId.value)
  }

  override def getEventSync(accountId: AccountId, eventId: CalendarEventId): Option[CalendarEvent] = {
    events.get(eventId.value)
  }

  // ===================================
  // ✅ NEW: SYNC METHODS - CALENDARS
  // ===================================

  override def createCalendarSync(accountId: AccountId, calendar: Calendar): Calendar = {
    val calendarId = "cal-" + UUID.randomUUID().toString.take(8)

    val newCalendar = calendar.copy(
      id = CalendarId(calendarId)
    )

    calendars.put(calendarId, newCalendar)
    newCalendar
  }

  override def updateCalendarSync(accountId: AccountId, calendarId: CalendarId, patch: JsObject): Calendar = {
    val existing = calendars.getOrElse(
      calendarId.value,
      throw new RuntimeException(s"Calendar not found: ${calendarId.value}")
    )

    val updated = existing.copy(
      name = (patch \ "name").asOpt[String].orElse(existing.name),
      description = (patch \ "description").asOpt[String].orElse(existing.description),
      color = (patch \ "color").asOpt[String].orElse(existing.color)
    )

    calendars.put(calendarId.value, updated)
    updated
  }

  override def deleteCalendarSync(accountId: AccountId, calendarId: CalendarId): Unit = {
    // Delete all events in this calendar first
    val eventsInCalendar = events.filter { case (_, event) =>
      event.calendarId.value == calendarId.value
    }.keys.toList

    eventsInCalendar.foreach(events.remove)

    // Delete the calendar
    calendars.remove(calendarId.value)
  }
}