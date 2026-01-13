package org.apache.james.jmap.method

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.cql.{PreparedStatement, Row}
import jakarta.inject.{Inject, Singleton}
import org.apache.james.jmap.core.AccountId
import org.apache.james.jmap.model.{Calendar, CalendarEvent, CalendarEventId, CalendarId, Participant}
import org.apache.james.mailbox.MailboxSession
import play.api.libs.json._
import reactor.core.scala.publisher.{SFlux, SMono}

import java.time.Instant
import java.util.UUID
import scala.jdk.CollectionConverters._

@Singleton
class CassandraCalendarRepository @Inject()(session: CqlSession) extends CalendarRepository {

  // ===================================
  // PREPARED STATEMENTS - CALENDARS
  // ===================================

  private val insertCalendarStmt: PreparedStatement = session.prepare(
    """INSERT INTO apache_james.calendars
      |(account_id, calendar_id, name, description, color, created_at, updated_at)
      |VALUES (?, ?, ?, ?, ?, ?, ?)""".stripMargin
  )

  private val selectCalendarsByAccountStmt: PreparedStatement = session.prepare(
    "SELECT * FROM apache_james.calendars WHERE account_id = ?"
  )

  private val selectCalendarByIdStmt: PreparedStatement = session.prepare(
    "SELECT * FROM apache_james.calendars WHERE account_id = ? AND calendar_id = ?"
  )

  private val updateCalendarStmt: PreparedStatement = session.prepare(
    """UPDATE apache_james.calendars
      |SET name = ?, description = ?, color = ?, updated_at = ?
      |WHERE account_id = ? AND calendar_id = ?""".stripMargin
  )

  private val deleteCalendarStmt: PreparedStatement = session.prepare(
    "DELETE FROM apache_james.calendars WHERE account_id = ? AND calendar_id = ?"
  )

  // ===================================
  // PREPARED STATEMENTS - EVENTS
  // ===================================

  private val insertEventStmt: PreparedStatement = session.prepare(
    """INSERT INTO apache_james.calendar_events
      |(account_id, event_id, calendar_id, title, description, location,
      | organizer_email, start_time, end_time, participants, created_at, updated_at)
      |VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin
  )

  private val selectEventsByAccountStmt: PreparedStatement = session.prepare(
    "SELECT * FROM apache_james.calendar_events WHERE account_id = ?"
  )

  private val selectEventByIdStmt: PreparedStatement = session.prepare(
    "SELECT * FROM apache_james.calendar_events WHERE account_id = ? AND event_id = ?"
  )

  private val updateEventStmt: PreparedStatement = session.prepare(
    """UPDATE apache_james.calendar_events
      |SET title = ?, description = ?, location = ?, start_time = ?,
      |    end_time = ?, participants = ?, updated_at = ?
      |WHERE account_id = ? AND event_id = ?""".stripMargin
  )

  private val deleteEventStmt: PreparedStatement = session.prepare(
    "DELETE FROM apache_james.calendar_events WHERE account_id = ? AND event_id = ?"
  )

  private val selectEventsByCalendarStmt: PreparedStatement = session.prepare(
    "SELECT * FROM apache_james.calendar_events WHERE calendar_id = ? ALLOW FILTERING"
  )

  // ===================================
  // HELPER METHODS
  // ===================================

  private def rowToCalendar(row: Row): Calendar = {
    Calendar(
      id = CalendarId(row.getString("calendar_id")),
      name = Option(row.getString("name")),
      description = Option(row.getString("description")),
      color = Option(row.getString("color"))
    )
  }

  private def rowToCalendarEvent(row: Row): CalendarEvent = {
    val participantsJson = Option(row.getString("participants")).getOrElse("[]")
    val participants = Json.parse(participantsJson).as[List[Participant]]

    CalendarEvent(
      id = CalendarEventId(row.getString("event_id")),
      calendarId = CalendarId(row.getString("calendar_id")),
      title = Option(row.getString("title")),
      description = Option(row.getString("description")),
      location = Option(row.getString("location")),
      organizerEmail = row.getString("organizer_email"),
      participants = participants,
      startTime = Option(row.getInstant("start_time")).map(_.toString),
      endTime = Option(row.getInstant("end_time")).map(_.toString)
    )
  }

  private def participantsToJson(participants: List[Participant]): String = {
    Json.toJson(participants).toString()
  }

  private def parseTimestamp(isoString: String): Instant = {
    Instant.parse(isoString)
  }

  // ===================================
  // CALENDAR METHODS - ASYNC (Get/Query)
  // ===================================

  override def getCalendars(accountId: AccountId, ids: Option[List[CalendarId]]): SMono[List[Calendar]] = {
    ids match {
      case Some(calendarIds) =>
        // Get specific calendars
        SFlux.fromIterable(calendarIds)
          .flatMap { calendarId =>
            SMono.fromCallable(() => {
                session.execute(selectCalendarByIdStmt.bind(accountId.id.value, calendarId.value)).one()
              })
              .map(row => if (row != null) Some(rowToCalendar(row)) else None)
              .filter(_.isDefined)
              .map(_.get)
          }
          .collectSeq()
          .map(_.toList)

      case None =>
        // Get all calendars for account
        SMono.fromCallable(() => {
          session.execute(selectCalendarsByAccountStmt.bind(accountId.id.value))
            .all()
            .asScala
            .map(rowToCalendar)
            .toList
        })
    }
  }

  override def getEvents(accountId: AccountId, ids: Option[List[CalendarEventId]]): SMono[List[CalendarEvent]] = {
    ids match {
      case Some(eventIds) =>
        SFlux.fromIterable(eventIds)
          .flatMap { eventId =>
            SMono.fromCallable(() => {
                session.execute(selectEventByIdStmt.bind(accountId.id.value, eventId.value)).one()
              })
              .map(row => if (row != null) Some(rowToCalendarEvent(row)) else None)
              .filter(_.isDefined)
              .map(_.get)
          }
          .collectSeq()
          .map(_.toList)

      case None =>
        SMono.fromCallable(() => {
          session.execute(selectEventsByAccountStmt.bind(accountId.id.value))
            .all()
            .asScala
            .map(rowToCalendarEvent)
            .toList
        })
    }
  }

  override def queryEvents(accountId: AccountId, filter: Option[String]): SMono[List[CalendarEventId]] = {
    SMono.fromCallable(() => {
      session.execute(selectEventsByAccountStmt.bind(accountId.id.value))
        .all()
        .asScala
        .map(row => CalendarEventId(row.getString("event_id")))
        .toList
    })
  }

  // ===================================
  // CALENDAR METHODS - SYNC (Set operations)
  // ===================================

  override def createCalendarSync(accountId: AccountId, calendar: Calendar): Calendar = {
    val calendarId = "cal-" + UUID.randomUUID().toString.take(8)
    val now = Instant.now()

    val newCalendar = calendar.copy(id = CalendarId(calendarId))

    session.execute(
      insertCalendarStmt.bind(
        accountId.id.value,
        calendarId,
        newCalendar.name.orNull,
        newCalendar.description.orNull,
        newCalendar.color.orNull,
        now,
        now
      )
    )

    newCalendar
  }

  override def updateCalendarSync(accountId: AccountId, calendarId: CalendarId, patch: JsObject): Calendar = {
    // Get existing calendar
    val existing = session.execute(
      selectCalendarByIdStmt.bind(accountId.id.value, calendarId.value)
    ).one()

    if (existing == null) {
      throw new RuntimeException(s"Calendar not found: ${calendarId.value}")
    }

    val existingCalendar = rowToCalendar(existing)

    // Apply patch
    val updated = existingCalendar.copy(
      name = (patch \ "name").asOpt[String].orElse(existingCalendar.name),
      description = (patch \ "description").asOpt[String].orElse(existingCalendar.description),
      color = (patch \ "color").asOpt[String].orElse(existingCalendar.color)
    )

    session.execute(
      updateCalendarStmt.bind(
        updated.name.orNull,
        updated.description.orNull,
        updated.color.orNull,
        Instant.now(),
        accountId.id.value,
        calendarId.value
      )
    )

    updated
  }

  override def deleteCalendarSync(accountId: AccountId, calendarId: CalendarId): Unit = {
    // Delete all events in this calendar first
    val events = session.execute(
      selectEventsByCalendarStmt.bind(calendarId.value)
    ).all().asScala

    events.foreach { row =>
      val eventId = row.getString("event_id")
      session.execute(
        deleteEventStmt.bind(accountId.id.value, eventId)
      )
    }

    // Delete the calendar
    session.execute(
      deleteCalendarStmt.bind(accountId.id.value, calendarId.value)
    )
  }

  // ===================================
  // EVENT METHODS - SYNC (Set operations)
  // ===================================

  override def createEventSync(accountId: AccountId, event: CalendarEvent, mailboxSession: MailboxSession): CalendarEvent = {
    val eventId = "evt-" + UUID.randomUUID().toString.take(8)
    val userEmail = mailboxSession.getUser.asString()
    val now = Instant.now()

    val newEvent = event.copy(
      id = CalendarEventId(eventId),
      organizerEmail = userEmail
    )

    val participantsJson = participantsToJson(newEvent.participants)
    val startTime = newEvent.startTime.map(parseTimestamp).orNull
    val endTime = newEvent.endTime.map(parseTimestamp).orNull

    session.execute(
      insertEventStmt.bind(
        accountId.id.value,
        eventId,
        newEvent.calendarId.value,
        newEvent.title.orNull,
        newEvent.description.orNull,
        newEvent.location.orNull,
        newEvent.organizerEmail,
        startTime,
        endTime,
        participantsJson,
        now,
        now
      )
    )

    newEvent
  }

  override def updateEventSync(accountId: AccountId, eventId: CalendarEventId, patch: JsObject): CalendarEvent = {
    // Get existing event
    val existing = session.execute(
      selectEventByIdStmt.bind(accountId.id.value, eventId.value)
    ).one()

    if (existing == null) {
      throw new RuntimeException(s"Event not found: ${eventId.value}")
    }

    val existingEvent = rowToCalendarEvent(existing)

    // Apply patch
    val updated = existingEvent.copy(
      title = (patch \ "title").asOpt[String].orElse(existingEvent.title),
      description = (patch \ "description").asOpt[String].orElse(existingEvent.description),
      location = (patch \ "location").asOpt[String].orElse(existingEvent.location),
      participants = (patch \ "participants").asOpt[List[Participant]].getOrElse(existingEvent.participants),
      startTime = (patch \ "startTime").asOpt[String].orElse(existingEvent.startTime),
      endTime = (patch \ "endTime").asOpt[String].orElse(existingEvent.endTime)
    )

    val participantsJson = participantsToJson(updated.participants)
    val startTime = updated.startTime.map(parseTimestamp).orNull
    val endTime = updated.endTime.map(parseTimestamp).orNull

    session.execute(
      updateEventStmt.bind(
        updated.title.orNull,
        updated.description.orNull,
        updated.location.orNull,
        startTime,
        endTime,
        participantsJson,
        Instant.now(),
        accountId.id.value,
        eventId.value
      )
    )

    updated
  }

  override def deleteEventSync(accountId: AccountId, eventId: CalendarEventId): Unit = {
    session.execute(
      deleteEventStmt.bind(accountId.id.value, eventId.value)
    )
  }

  override def getEventSync(accountId: AccountId, eventId: CalendarEventId): Option[CalendarEvent] = {
    val result = session.execute(
      selectEventByIdStmt.bind(accountId.id.value, eventId.value)
    ).one()

    Option(result).map(rowToCalendarEvent)
  }
}