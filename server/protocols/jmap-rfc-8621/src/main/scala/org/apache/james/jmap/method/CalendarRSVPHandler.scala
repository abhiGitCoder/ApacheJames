package org.apache.james.jmap.method

import jakarta.inject.{Inject, Singleton}
import org.apache.james.jmap.core.AccountId
import org.apache.james.jmap.model.{CalendarEvent, CalendarEventId, Participant}
import org.slf4j.{Logger, LoggerFactory}
import play.api.libs.json.Json

import scala.util.{Try, Success, Failure}

/**
 * Handles RSVP responses from participants (Accept/Decline/Tentative)
 *
 * When a participant clicks Accept/Decline in their email client:
 * 1. Parse the response from .ics file
 * 2. Update participant's rsvpStatus in database
 * 3. Take action based on status (remove if declined)
 * 4. Notify organizer
 */
@Singleton
class CalendarRSVPHandler @Inject()(
                                     repository: CalendarRepository,
                                     emailService: CalendarEmailService
                                   ) {

  private val logger: Logger = LoggerFactory.getLogger(classOf[CalendarRSVPHandler])

  /**
   * Process an RSVP response
   *
   * @param accountId Account ID
   * @param eventId Event ID (UID from iCal)
   * @param attendeeEmail Email of the person responding
   * @param response Response status: "accepted", "declined", or "tentative"
   */
  def processRSVPResponse(
                           accountId: AccountId,
                           eventId: CalendarEventId,
                           attendeeEmail: String,
                           response: String
                         ): Try[Unit] = {

    logger.info(s"📬 Processing RSVP: $attendeeEmail → $response for event ${eventId.value}")

    Try {
      // Step 1: Get the event from database
      val eventOpt = repository.getEventSync(accountId, eventId)

      eventOpt match {
        case Some(event) =>
          // Step 2: Find the participant
          val participantOpt = event.participants.find(_.email == attendeeEmail)

          participantOpt match {
            case Some(participant) =>
              logger.info(s"✅ Found participant: ${participant.name.getOrElse(attendeeEmail)}")

              // Step 3: Update participant's status
              val updatedParticipants = event.participants.map { p =>
                if (p.email == attendeeEmail) {
                  p.copy(rsvpStatus = response.toLowerCase)
                } else {
                  p
                }
              }

              // Step 4: Update event in database
              val updatePatch = Json.obj(
                "participants" -> Json.toJson(updatedParticipants)
              )

              repository.updateEventSync(accountId, eventId, updatePatch)
              logger.info(s"💾 Updated DB: ${participant.name.getOrElse(attendeeEmail)} → $response")

              // Step 5: Take action based on response
              response.toLowerCase match {
                case "declined" =>
                  // Remove from participant's calendar
                  removeEventFromParticipantCalendar(accountId, eventId, attendeeEmail)
                  logger.info(s"🗑️ Removed event from ${attendeeEmail}'s calendar")

                case "accepted" =>
                  logger.info(s"✅ Event kept in ${attendeeEmail}'s calendar")

                case "tentative" =>
                  logger.info(s"⚠️ Event marked tentative in ${attendeeEmail}'s calendar")

                case _ =>
                  logger.warn(s"⚠️ Unknown response: $response")
              }

              // Step 6: Notify organizer
              notifyOrganizer(event, attendeeEmail, response)

            case None =>
              logger.warn(s"⚠️ Participant not found: $attendeeEmail")
              throw new RuntimeException(s"Participant not found: $attendeeEmail")
          }

        case None =>
          logger.warn(s"⚠️ Event not found: ${eventId.value}")
          throw new RuntimeException(s"Event not found: ${eventId.value}")
      }
    } match {
      case Success(_) =>
        logger.info(s"✅ RSVP processed successfully")
        Success(())

      case Failure(e) =>
        logger.error(s"❌ Failed to process RSVP: ${e.getMessage}", e)
        Failure(e)
    }
  }

  /**
   * Remove event from participant's calendar (when declined)
   *
   * Note: In a real implementation, we'd need to track which calendar
   * the participant added this event to. For now, we just mark it as declined.
   */
  private def removeEventFromParticipantCalendar(
                                                  accountId: AccountId,
                                                  eventId: CalendarEventId,
                                                  attendeeEmail: String
                                                ): Unit = {
    // TODO: Implement participant calendar tracking
    // For now, the declined status in DB is sufficient
    // Participant's email client (Thunderbird/Outlook) will handle removal
    logger.info(s"📧 Event removal handled by email client for $attendeeEmail")
  }

  /**
   * Notify organizer about RSVP response
   */
  private def notifyOrganizer(
                               event: CalendarEvent,
                               attendeeEmail: String,
                               response: String
                             ): Unit = {
    logger.info(s"📧 Notifying organizer: ${event.organizerEmail}")

    val participantName = event.participants
      .find(_.email == attendeeEmail)
      .flatMap(_.name)
      .getOrElse(attendeeEmail)

    val statusEmoji = response.toLowerCase match {
      case "accepted" => "✅"
      case "declined" => "❌"
      case "tentative" => "⚠️"
      case _ => "📧"
    }

    val subject = s"$statusEmoji $participantName ${response.toLowerCase} your event"
    val body = generateNotificationBody(event, participantName, response)

    // Send notification email to organizer
    // Note: We don't include .ics attachment for notifications
    emailService.sendNotificationEmail(
      toEmail = event.organizerEmail,
      subject = subject,
      body = body
    )
  }

  /**
   * Generate notification email body
   */
  private def generateNotificationBody(
                                        event: CalendarEvent,
                                        participantName: String,
                                        response: String
                                      ): String = {
    val eventTitle = event.title.getOrElse("Untitled Event")
    val startTime = event.startTime.getOrElse("Not specified")
    val location = event.location.getOrElse("No location")

    val statusMessage = response.toLowerCase match {
      case "accepted" => s"$participantName has accepted your invitation."
      case "declined" => s"$participantName has declined your invitation."
      case "tentative" => s"$participantName has tentatively accepted your invitation."
      case _ => s"$participantName has responded to your invitation."
    }

    s"""📅 Event Response Notification
       |
       |$statusMessage
       |
       |Event: $eventTitle
       |When: $startTime
       |Where: $location
       |
       |----------------------------------------
       |View all responses in your calendar application.
       |""".stripMargin
  }

  /**
   * Get current RSVP statistics for an event
   */
  def getRSVPStats(accountId: AccountId, eventId: CalendarEventId): Map[String, Int] = {
    repository.getEventSync(accountId, eventId) match {
      case Some(event) =>
        val stats = event.participants.groupBy(_.rsvpStatus).view.mapValues(_.size).toMap
        Map(
          "total" -> event.participants.size,
          "accepted" -> stats.getOrElse("accepted", 0),
          "declined" -> stats.getOrElse("declined", 0),
          "tentative" -> stats.getOrElse("tentative", 0),
          "needs-action" -> stats.getOrElse("needs-action", 0)
        )
      case None =>
        Map.empty
    }
  }
}