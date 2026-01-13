package org.apache.james.jmap.method

import jakarta.inject.{Inject, Singleton}
import org.apache.james.jmap.model.{CalendarEvent, Participant}
import org.apache.james.mailbox.{MailboxManager, MailboxSession, MessageManager}
import org.apache.james.mailbox.model.MailboxPath
import org.apache.james.mailbox.exception.MailboxNotFoundException
import org.apache.james.core.Username
import org.slf4j.{Logger, LoggerFactory}
import reactor.core.scala.publisher.SMono
import java.util.Date

@Singleton
class CalendarEmailService @Inject()(mailboxManager: MailboxManager) {

  private val logger: Logger = LoggerFactory.getLogger(classOf[CalendarEmailService])

  def sendEventInvitation(event: CalendarEvent): Unit = {
    logger.info(s"📧 Sending invitation for event: ${event.id.value}")

    val icalContent = generateICalInvitation(event, "REQUEST")

    // Send to organizer
    val recipientEmail = extractValidEmail(event.organizerEmail)
    deliverEmailAsync(
      toEmail = recipientEmail,
      subject = s"Calendar Event Created: ${event.title.getOrElse("Untitled")}",
      body = generateInvitationBody(event),
      icalContent = icalContent
    ).subscribe(
      _ => logger.info(s"✅ Invitation delivered to inbox for event: ${event.id.value}"),
      err => logger.error(s"❌ Error sending invitation: ${err.getMessage}", err)
    )

    // Send to participants
    event.participants.foreach { participant =>
      logger.info(s"📤 Sending invitation to participant: ${participant.email}")
      deliverEmailAsync(
        toEmail = participant.email,
        subject = s"Calendar Event Created: ${event.title.getOrElse("Untitled")}",
        body = generateInvitationBody(event),
        icalContent = icalContent
      ).subscribe(
        _ => logger.info(s"✅ Invitation delivered to: ${participant.email}"),
        err => logger.error(s"❌ Error sending to ${participant.email}: ${err.getMessage}", err)
      )
    }
  }

  def sendEventUpdate(event: CalendarEvent): Unit = {
    logger.info(s"📧 Sending update for event: ${event.id.value}")

    val icalContent = generateICalInvitation(event, "REQUEST")

    // Send to organizer
    val recipientEmail = extractValidEmail(event.organizerEmail)
    deliverEmailAsync(
      toEmail = recipientEmail,
      subject = s"Calendar Event Updated: ${event.title.getOrElse("Untitled")}",
      body = generateUpdateBody(event),
      icalContent = icalContent,
      method = "REQUEST"
    ).subscribe(
      _ => logger.info(s"✅ Update delivered to inbox for event: ${event.id.value}"),
      err => logger.error(s"❌ Error sending update: ${err.getMessage}", err)
    )

    // Send to current participants (those still in the event)
    event.participants.foreach { participant =>
      logger.info(s"📤 Sending update to participant: ${participant.email}")
      deliverEmailAsync(
        toEmail = participant.email,
        subject = s"Calendar Event Updated: ${event.title.getOrElse("Untitled")}",
        body = generateUpdateBody(event),
        icalContent = icalContent,
        method = "REQUEST"
      ).subscribe(
        _ => logger.info(s"✅ Update delivered to: ${participant.email}"),
        err => logger.error(s"❌ Error sending to ${participant.email}: ${err.getMessage}", err)
      )
    }
  }

  // ✅ NEW: Send cancellation to removed participants
  def sendRemovedParticipantNotification(event: CalendarEvent, removedParticipants: List[Participant]): Unit = {
    logger.info(s"📧 Sending removal notifications for event: ${event.id.value}")

    val icalContent = generateICalInvitation(event, "CANCEL")

    removedParticipants.foreach { participant =>
      logger.info(s"📤 Notifying removed participant: ${participant.email}")
      deliverEmailAsync(
        toEmail = participant.email,
        subject = s"You've been removed from: ${event.title.getOrElse("Untitled")}",
        body = generateRemovedParticipantBody(event, participant),
        icalContent = icalContent,
        method = "CANCEL"
      ).subscribe(
        _ => logger.info(s"✅ Removal notification sent to: ${participant.email}"),
        err => logger.error(s"❌ Error notifying ${participant.email}: ${err.getMessage}", err)
      )
    }
  }

  def sendEventCancellation(event: CalendarEvent): Unit = {
    logger.info(s"📧 Sending cancellation for event: ${event.id.value}")

    val icalContent = generateICalInvitation(event, "CANCEL")

    // Send to organizer
    val recipientEmail = extractValidEmail(event.organizerEmail)
    deliverEmailAsync(
      toEmail = recipientEmail,
      subject = s"Calendar Event Cancelled: ${event.title.getOrElse("Untitled")}",
      body = generateCancellationBody(event),
      icalContent = icalContent,
      method = "CANCEL"  // ✅ FIXED: Use CANCEL method
    ).subscribe(
      _ => logger.info(s"✅ Cancellation delivered to inbox for event: ${event.id.value}"),
      err => logger.error(s"❌ Error sending cancellation: ${err.getMessage}", err)
    )

    // Send to participants
    event.participants.foreach { participant =>
      logger.info(s"📤 Sending cancellation to participant: ${participant.email}")
      deliverEmailAsync(
        toEmail = participant.email,
        subject = s"Calendar Event Cancelled: ${event.title.getOrElse("Untitled")}",
        body = generateCancellationBody(event),
        icalContent = icalContent,
        method = "CANCEL"  // ✅ FIXED: Use CANCEL method
      ).subscribe(
        _ => logger.info(s"✅ Cancellation delivered to: ${participant.email}"),
        err => logger.error(s"❌ Error sending to ${participant.email}: ${err.getMessage}", err)
      )
    }
  }

  private def extractValidEmail(emailOrHash: String): String = {
    if (emailOrHash.contains("@")) {
      emailOrHash
    } else {
      logger.warn(s"⚠️ Invalid email (looks like accountId hash): $emailOrHash - skipping email delivery")
      throw new IllegalArgumentException(s"Invalid email address: $emailOrHash")
    }
  }

  private def deliverEmailAsync(
                                 toEmail: String,
                                 subject: String,
                                 body: String,
                                 icalContent: String,
                                 method: String = "REQUEST"  // ✅ NEW: Dynamic method parameter
                               ): SMono[Unit] = {

    val username = Username.of(toEmail)
    val session: MailboxSession = mailboxManager.createSystemSession(username)

    logger.info(s"📬 Delivering email to: $toEmail")

    val inboxPath = MailboxPath.inbox(session)
    val emailContent = createEmailWithICalAttachment(
      from = s"calendar@${extractDomain(toEmail)}",
      to = toEmail,
      subject = subject,
      body = body,
      icalContent = icalContent,
      method = method  // ✅ Pass method through
    )

    SMono.fromPublisher(mailboxManager.getMailboxReactive(inboxPath, session))
      .onErrorResume {
        case _: MailboxNotFoundException =>
          logger.info(s"📥 INBOX not found for $toEmail, creating it...")
          SMono.fromPublisher(mailboxManager.createMailboxReactive(inboxPath, session))
            .flatMap(_ => SMono.fromPublisher(mailboxManager.getMailboxReactive(inboxPath, session)))
        case other =>
          SMono.error(other)
      }
      .flatMap { inbox =>
        val appendCommand = MessageManager.AppendCommand.builder()
          .recent()
          .build(emailContent)

        SMono.fromPublisher(inbox.appendMessageReactive(appendCommand, session))
      }
      .map { _ =>
        logger.info(s"✉️ Email successfully delivered to $toEmail inbox")
      }
      .doFinally(_ => mailboxManager.endProcessingRequest(session))
  }

  private def createEmailWithICalAttachment(
                                             from: String,
                                             to: String,
                                             subject: String,
                                             body: String,
                                             icalContent: String,
                                             method: String = "REQUEST"  // ✅ NEW: Dynamic method parameter
                                           ): String = {

    val timestamp = new Date().toString

    s"""From: $from
       |To: $to
       |Subject: $subject
       |Date: $timestamp
       |MIME-Version: 1.0
       |Content-Type: multipart/mixed; boundary="boundary-main"
       |
       |--boundary-main
       |Content-Type: multipart/alternative; boundary="boundary-alt"
       |
       |--boundary-alt
       |Content-Type: text/plain; charset=UTF-8
       |Content-Transfer-Encoding: 7bit
       |
       |$body
       |
       |--boundary-alt
       |Content-Type: text/html; charset=UTF-8
       |Content-Transfer-Encoding: 7bit
       |
       |<html>
       |<body>
       |<h2>Calendar Event Notification</h2>
       |<pre>$body</pre>
       |<p><em>This is an automated calendar notification from Apache James.</em></p>
       |</body>
       |</html>
       |
       |--boundary-alt--
       |
       |--boundary-main
       |Content-Type: text/calendar; charset=UTF-8; method=$method; name="invite.ics"
       |Content-Transfer-Encoding: 7bit
       |Content-Disposition: attachment; filename="invite.ics"
       |
       |$icalContent
       |
       |--boundary-main--
       |""".stripMargin
  }

  private def extractDomain(email: String): String = {
    email.split("@").lastOption.getOrElse("example.com")
  }

  // ✅ Convert ISO 8601 format to iCal format
  // Input: "2025-03-20T10:00:00Z"
  // Output: "20250320T100000Z"
  private def convertToICalFormat(isoDateTime: String): String = {
    try {
      // Remove hyphens and colons: 2025-03-20T10:00:00Z -> 20250320T100000Z
      isoDateTime.replace("-", "").replace(":", "")
    } catch {
      case _: Exception => isoDateTime
    }
  }

  private def generateICalInvitation(event: CalendarEvent, method: String): String = {
    val uid = event.id.value
    val title = event.title.getOrElse("Untitled Event")
    val description = event.description.getOrElse("")
    val location = event.location.getOrElse("")
    val organizer = event.organizerEmail

    val now = new Date()
    val timestamp = new java.text.SimpleDateFormat("yyyyMMdd'T'HHmmss'Z'").format(now)

    // ✅ FIXED: Convert ISO 8601 to iCal format
    val startTime = event.startTime.map(convertToICalFormat).getOrElse("20250120T100000Z")
    val endTime = event.endTime.map(convertToICalFormat).getOrElse("20250120T110000Z")

    // ✅ NEW: Build ATTENDEE lines (one per line, no blank line if empty)
    val attendeeLines = if (event.participants.nonEmpty) {
      event.participants.map { p =>
        val cn = p.name.map(n => s";CN=\"$n\"").getOrElse("")
        val role = if (p.role == "optional") "OPT-PARTICIPANT" else "REQ-PARTICIPANT"
        val partstat = p.rsvpStatus.toUpperCase match {
          case "ACCEPTED" => "ACCEPTED"
          case "DECLINED" => "DECLINED"
          case "TENTATIVE" => "TENTATIVE"
          case _ => "NEEDS-ACTION"
        }
        s"ATTENDEE$cn;ROLE=$role;PARTSTAT=$partstat;RSVP=TRUE:mailto:${p.email}"
      }.mkString("\n")
    } else {
      "" // Empty string, no extra newline
    }

    // ✅ Build iCal with ATTENDEE lines inserted properly - NOW WITH REAL TIMES
    val baseIcal = s"""BEGIN:VCALENDAR
VERSION:2.0
PRODID:-//Apache James//JMAP Calendar//EN
METHOD:$method
CALSCALE:GREGORIAN
BEGIN:VEVENT
UID:$uid
DTSTAMP:$timestamp
DTSTART:$startTime
DTEND:$endTime
SUMMARY:$title
DESCRIPTION:$description
LOCATION:$location
ORGANIZER:mailto:$organizer"""

    val statusSection = """STATUS:CONFIRMED
SEQUENCE:0
TRANSP:OPAQUE
END:VEVENT
END:VCALENDAR"""

    // Combine with attendees if present
    if (attendeeLines.nonEmpty) {
      s"$baseIcal\n$attendeeLines\n$statusSection"
    } else {
      s"$baseIcal\n$statusSection"
    }
  }

  private def generateInvitationBody(event: CalendarEvent): String = {
    val title = event.title.getOrElse("Untitled Event")
    val description = event.description.getOrElse("No description")
    val location = event.location.getOrElse("No location specified")
    val organizer = event.organizerEmail

    // ✅ Format participants as bullet list
    val participantList = if (event.participants.nonEmpty) {
      "\n\nParticipants:\n" + event.participants.map { p =>
        val name = p.name.getOrElse(p.email)
        val roleText = if (p.role == "optional") " [Optional]" else ""
        s"  • $name ($roleText${p.rsvpStatus})"
      }.mkString("\n")
    } else {
      "\n\nParticipants: None"
    }

    s"""📅 Calendar Event Created
       |
       |Event: $title
       |Organizer: $organizer
       |Location: $location$participantList
       |
       |Description:
       |$description
       |
       |----------------------------------------
       |This event has been added to your calendar.
       |You can view it in your email client's calendar view.
       |""".stripMargin
  }

  private def generateUpdateBody(event: CalendarEvent): String = {
    val title = event.title.getOrElse("Untitled Event")

    s"""📅 Calendar Event Updated
       |
       |Event: $title
       |
       |This event has been modified. Please check your calendar for the latest details.
       |
       |----------------------------------------
       |If you have already accepted this event, your calendar should be updated automatically.
       |""".stripMargin
  }

  private def generateCancellationBody(event: CalendarEvent): String = {
    val title = event.title.getOrElse("Untitled Event")
    val organizer = event.organizerEmail

    s"""📅 Calendar Event Cancelled
       |
       |Event: $title
       |Organizer: $organizer
       |
       |This event has been cancelled and removed from your calendar.
       |
       |----------------------------------------
       |You do not need to take any action.
       |""".stripMargin
  }

  // ✅ NEW: Body for removed participants
  private def generateRemovedParticipantBody(event: CalendarEvent, participant: Participant): String = {
    val title = event.title.getOrElse("Untitled Event")
    val organizer = event.organizerEmail

    s"""📅 You've Been Removed from Event
       |
       |Event: $title
       |Organizer: $organizer
       |
       |You have been removed from this event by the organizer.
       |This event has been removed from your calendar.
       |
       |----------------------------------------
       |You do not need to take any action.
       |""".stripMargin
  }

  // ✅ NEW: Send notification email (no .ics attachment)
  def sendNotificationEmail(toEmail: String, subject: String, body: String): Unit = {
    logger.info(s"📧 Sending notification to: $toEmail")

    val username = Username.of(toEmail)
    val session: MailboxSession = mailboxManager.createSystemSession(username)
    val inboxPath = MailboxPath.inbox(session)

    // Create simple email (no .ics attachment)
    val emailContent = createSimpleEmail(
      from = s"calendar@${extractDomain(toEmail)}",
      to = toEmail,
      subject = subject,
      body = body
    )

    try {
      val inbox = mailboxManager.getMailbox(inboxPath, session)
      val appendCommand = MessageManager.AppendCommand.builder()
        .recent()
        .build(emailContent)

      inbox.appendMessage(appendCommand, session)
      logger.info(s"✅ Notification delivered to: $toEmail")
    } catch {
      case _: MailboxNotFoundException =>
        logger.info(s"📥 INBOX not found for $toEmail, creating it...")
        mailboxManager.createMailbox(inboxPath, session)
        val inbox = mailboxManager.getMailbox(inboxPath, session)
        val appendCommand = MessageManager.AppendCommand.builder()
          .recent()
          .build(emailContent)
        inbox.appendMessage(appendCommand, session)
        logger.info(s"✅ Notification delivered to: $toEmail")
      case e: Exception =>
        logger.error(s"❌ Error sending notification: ${e.getMessage}", e)
    } finally {
      mailboxManager.endProcessingRequest(session)
    }
  }

  // ✅ NEW: Create simple email without .ics attachment
  private def createSimpleEmail(
                                 from: String,
                                 to: String,
                                 subject: String,
                                 body: String
                               ): String = {
    val timestamp = new Date().toString

    s"""From: $from
       |To: $to
       |Subject: $subject
       |Date: $timestamp
       |MIME-Version: 1.0
       |Content-Type: text/plain; charset=UTF-8
       |
       |$body
       |""".stripMargin
  }
}