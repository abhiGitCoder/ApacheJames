package org.apache.james.jmap.method

import org.apache.james.jmap.core.AccountId
import org.apache.james.jmap.model.{Calendar, CalendarEvent, CalendarEventId, CalendarId}
import org.apache.james.mailbox.MailboxSession
import play.api.libs.json.JsObject
import reactor.core.scala.publisher.SMono

trait CalendarRepository {

  // Async methods (for Get/Query)
  def getCalendars(accountId: AccountId, ids: Option[List[CalendarId]]): SMono[List[Calendar]]
  def getEvents(accountId: AccountId, ids: Option[List[CalendarEventId]]): SMono[List[CalendarEvent]]
  def queryEvents(accountId: AccountId, filter: Option[String]): SMono[List[CalendarEventId]]

  // Sync methods for Events (for Set operations)
  def createEventSync(accountId: AccountId, event: CalendarEvent, session: MailboxSession): CalendarEvent
  def updateEventSync(accountId: AccountId, eventId: CalendarEventId, patch: JsObject): CalendarEvent
  def deleteEventSync(accountId: AccountId, eventId: CalendarEventId): Unit
  def getEventSync(accountId: AccountId, eventId: CalendarEventId): Option[CalendarEvent]

  // ✅ NEW: Sync methods for Calendars (for Set operations)
  def createCalendarSync(accountId: AccountId, calendar: Calendar): Calendar
  def updateCalendarSync(accountId: AccountId, calendarId: CalendarId, patch: JsObject): Calendar
  def deleteCalendarSync(accountId: AccountId, calendarId: CalendarId): Unit
}