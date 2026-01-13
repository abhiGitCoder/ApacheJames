package org.apache.james.jmap.method

import eu.timepit.refined.auto._
import jakarta.inject.Inject
import org.apache.james.jmap.core.CapabilityIdentifier.CapabilityIdentifier
import org.apache.james.jmap.core.Invocation.{Arguments, MethodName}
import org.apache.james.jmap.core.SetError.SetErrorDescription
import org.apache.james.jmap.core.{AccountId, CalendarsCapability, Invocation, SessionTranslator, SetError}
import org.apache.james.jmap.model._
import org.apache.james.jmap.routes.SessionSupplier
import org.apache.james.mailbox.MailboxSession
import org.apache.james.metrics.api.MetricFactory
import org.slf4j.{Logger, LoggerFactory}
import play.api.libs.json._
import reactor.core.scala.publisher.{SFlux, SMono}

class CalendarSetMethod @Inject()(
                                   val metricFactory: MetricFactory,
                                   val sessionSupplier: SessionSupplier,
                                   val sessionTranslator: SessionTranslator,
                                   val repository: CalendarRepository
                                 ) extends MethodRequiringAccountId[CalendarSetRequest] {

  private val logger: Logger = LoggerFactory.getLogger(classOf[CalendarSetMethod])

  override val methodName: MethodName = MethodName("Calendar/set")
  override val requiredCapabilities: Set[CapabilityIdentifier] = Set(CalendarsCapability.identifier)

  override def doProcess(
                          capabilities: Set[CapabilityIdentifier],
                          invocation: InvocationWithContext,
                          mailboxSession: MailboxSession,
                          request: CalendarSetRequest
                        ): SMono[InvocationWithContext] = {

    val accountId = request.accountId

    // Process creates
    val createResults: SMono[Map[String, Either[SetError, Calendar]]] =
      request.create match {
        case Some(creates) =>
          SFlux.fromIterable(creates)
            .flatMap { case (clientId, calendar) =>
              SMono.fromCallable(() => repository.createCalendarSync(accountId, calendar))
                .map { createdCalendar =>
                  logger.info(s"✅ Calendar created: ${createdCalendar.id.value} - ${createdCalendar.name.getOrElse("Untitled")}")
                  clientId -> Right(createdCalendar)
                }
                .onErrorResume(e =>
                  SMono.just(clientId -> Left(SetError.serverFail(SetErrorDescription(e.getMessage))))
                )
            }
            .collectSeq()
            .map(_.toMap)
        case None => SMono.just(Map.empty)
      }

    // Process updates
    val updateResults: SMono[Map[CalendarId, Either[SetError, Calendar]]] =
      request.update match {
        case Some(updates) =>
          SFlux.fromIterable(updates)
            .flatMap { case (calendarId, patch) =>
              SMono.fromCallable(() => repository.updateCalendarSync(accountId, calendarId, patch))
                .map { updatedCalendar =>
                  logger.info(s"✅ Calendar updated: ${updatedCalendar.id.value}")
                  calendarId -> Right(updatedCalendar)
                }
                .onErrorResume(e =>
                  SMono.just(calendarId -> Left(SetError.serverFail(SetErrorDescription(e.getMessage))))
                )
            }
            .collectSeq()
            .map(_.toMap)
        case None => SMono.just(Map.empty)
      }

    // Process destroys
    val destroyResults: SMono[Map[CalendarId, Either[SetError, Unit]]] =
      request.destroy match {
        case Some(destroys) =>
          SFlux.fromIterable(destroys)
            .flatMap { calendarId =>
              SMono.fromCallable(() => repository.deleteCalendarSync(accountId, calendarId))
                .map { _ =>
                  logger.info(s"✅ Calendar deleted: ${calendarId.value}")
                  calendarId -> Right(())
                }
                .onErrorResume(e =>
                  SMono.just(calendarId -> Left(SetError.serverFail(SetErrorDescription(e.getMessage))))
                )
            }
            .collectSeq()
            .map(_.toMap)
        case None => SMono.just(Map.empty)
      }

    // Combine results
    for {
      creates <- createResults
      updates <- updateResults
      destroys <- destroyResults
    } yield {
      val response = CalendarSetResponse(
        accountId = accountId,
        created = if (creates.isEmpty) None else Some(creates.collect { case (id, Right(cal)) => id -> cal }),
        updated = if (updates.isEmpty) None else Some(updates.collect { case (id, Right(cal)) => id.value -> cal }),
        destroyed = if (destroys.isEmpty) None else Some(destroys.collect { case (id, Right(_)) => id.value }.toSet),
        notCreated = if (creates.isEmpty) None else Some(creates.collect { case (id, Left(error)) => id -> error }),
        notUpdated = if (updates.isEmpty) None else Some(updates.collect { case (id, Left(error)) => id.value -> error }),
        notDestroyed = if (destroys.isEmpty) None else Some(destroys.collect { case (id, Left(error)) => id.value -> error })
      )

      InvocationWithContext(
        invocation = Invocation(
          methodName = methodName,
          arguments = Arguments(Json.toJson(response).as[JsObject]),
          methodCallId = invocation.invocation.methodCallId
        ),
        processingContext = invocation.processingContext
      )
    }
  }

  override def getRequest(mailboxSession: MailboxSession, invocation: Invocation): Either[Exception, CalendarSetRequest] = {
    invocation.arguments.value.validate[CalendarSetRequest] match {
      case JsSuccess(request, _) => Right(request)
      case JsError(errors) => Left(new IllegalArgumentException(s"Invalid Calendar/set request: $errors"))
    }
  }
}

// ===================================
// REQUEST/RESPONSE MODELS
// ===================================

case class CalendarSetRequest(
                               accountId: AccountId,
                               create: Option[Map[String, Calendar]] = None,
                               update: Option[Map[CalendarId, JsObject]] = None,
                               destroy: Option[Set[CalendarId]] = None
                             ) extends WithAccountId

object CalendarSetRequest {
  import AccountIdFormats._

  // Custom reads for Calendar
  implicit val calendarReads: Reads[Calendar] = (json: JsValue) => {
    for {
      id <- (json \ "id").validateOpt[String].map(_.map(CalendarId(_)).getOrElse(CalendarId("new")))
      name <- (json \ "name").validateOpt[String]
      description <- (json \ "description").validateOpt[String]
      color <- (json \ "color").validateOpt[String]
    } yield Calendar(id, name, description, color)
  }

  implicit val reads: Reads[CalendarSetRequest] = (json: JsValue) => {
    for {
      accountId <- (json \ "accountId").validate[AccountId]
      create <- (json \ "create").validateOpt[Map[String, Calendar]]
      update <- (json \ "update").validateOpt[Map[String, JsObject]].map(_.map { m =>
        m.map { case (k, v) => CalendarId(k) -> v }
      })
      destroy <- (json \ "destroy").validateOpt[Set[String]].map(_.map(_.map(CalendarId(_))))
    } yield CalendarSetRequest(accountId, create, update, destroy)
  }
}

case class CalendarSetResponse(
                                accountId: AccountId,
                                created: Option[Map[String, Calendar]] = None,
                                updated: Option[Map[String, Calendar]] = None,
                                destroyed: Option[Set[String]] = None,
                                notCreated: Option[Map[String, SetError]] = None,
                                notUpdated: Option[Map[String, SetError]] = None,
                                notDestroyed: Option[Map[String, SetError]] = None
                              )

object CalendarSetResponse {
  import AccountIdFormats._

  implicit val setErrorWrites: Writes[SetError] = (error: SetError) => Json.obj(
    "type" -> error.`type`.value,
    "description" -> error.description.toString
  )

  implicit val writes: OWrites[CalendarSetResponse] = (response: CalendarSetResponse) => {
    Json.obj(
      "accountId" -> response.accountId,
      "created" -> response.created,
      "updated" -> response.updated,
      "destroyed" -> response.destroyed,
      "notCreated" -> response.notCreated,
      "notUpdated" -> response.notUpdated,
      "notDestroyed" -> response.notDestroyed
    )
  }
}