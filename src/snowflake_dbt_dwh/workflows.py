"""Linked analytics fixtures for requirements sections 6 and 7.

FHIR resources use R4-shaped fields. Caremate-only types are explicit fixture
contracts; their schemas must be mapped to the actual fork before app ingestion.
"""

import json
from datetime import timedelta


def add_workflows(settings, events, emit, uid, ref, projects, clinics):
    from .generator import iso

    start = settings.start_time
    snapshot = list(events)
    patients = [
        e
        for e in snapshot
        if e.resource_type == "Patient"
        and json.loads(e.row["content"]).get("telecom") is None
    ]
    for index, patient_event in enumerate(patients):
        project, patient = patient_event.project_id, patient_event.id
        body = json.loads(patient_event.row["content"])
        organization = body["managingOrganization"]["reference"].split("/")[1]
        practitioner = body["generalPractitioner"][0]["reference"].split("/")[1]
        base = patient_event.at + timedelta(hours=1)

        def put(
            resource,
            label,
            fields,
            at=base,
            *,
            index=index,
            patient=patient,
            organization=organization,
            project=project,
        ):
            payload = {
                "resourceType": resource,
                "id": uid(f"workflow:{index}:{label}"),
                **fields,
            }
            if resource in {
                "Encounter",
                "Observation",
                "ServiceRequest",
                "Specimen",
                "DiagnosticReport",
                "Condition",
                "MedicationRequest",
                "MedicationDispense",
                "MedicationAdministration",
                "Procedure",
                "Invoice",
                "AdverseEvent",
                "Communication",
                "Queue",
                "PlanSubscription",
                "PatientPoint",
                "PointEvent",
                "Reward",
                "BroadcastMessage",
                "DeviceToken",
                "NotificationMessage",
                "SmartHealthLink",
                "SmartHealthLinkAccess",
                "TrialEligibilityResult",
                "AEBatch",
                "AEBatchDetail",
                "CallRequest",
                "AlertEvent",
            }:
                payload.setdefault("subject", ref("Patient", patient))
            payload.setdefault(
                "meta", {"compartment": [{"reference": f"Organization/{organization}"}]}
            )
            return emit(payload, project, at)

        location = put(
            "Location",
            "location",
            {
                "status": "active",
                "name": "Synthetic consult room",
                "managingOrganization": ref("Organization", organization),
            },
        )
        service = put(
            "HealthcareService",
            "service",
            {
                "active": True,
                "providedBy": ref("Organization", organization),
                "location": [ref("Location", location["id"])],
                "name": "Synthetic outpatient service",
            },
        )
        put(
            "PractitionerRole",
            "provider-role",
            {
                "active": True,
                "practitioner": ref("Practitioner", practitioner),
                "organization": ref("Organization", organization),
                "healthcareService": [ref("HealthcareService", service["id"])],
            },
        )
        schedule = put(
            "Schedule",
            "schedule",
            {
                "active": True,
                "actor": [ref("Practitioner", practitioner)],
                "planningHorizon": {
                    "start": iso(base),
                    "end": iso(start + timedelta(days=settings.days)),
                },
            },
        )
        # A payer is distinct from the provider organization.
        payer = put(
            "Organization", "payer", {"active": True, "name": "Synthetic payer"}
        )
        insurance = put(
            "InsurancePlan",
            "insurance",
            {
                "status": "active",
                "name": "Synthetic insurance",
                "ownedBy": ref("Organization", payer["id"]),
            },
        )
        coverage = put(
            "Coverage",
            "coverage",
            {
                "status": "active",
                "beneficiary": ref("Patient", patient),
                "payor": [ref("Organization", payer["id"])],
                "extension": [
                    {
                        "url": "urn:synthetic:insurance-plan",
                        "valueReference": ref("InsurancePlan", insurance["id"]),
                    }
                ],
            },
        )
        put(
            "Plan",
            "subscription-plan",
            {"name": "Synthetic membership", "status": "active"},
        )
        put(
            "PlanSubscription",
            "subscription",
            {
                "plan": ref("Plan", uid(f"workflow:{index}:subscription-plan")),
                "status": "active",
            },
        )
        encounters = [
            e
            for e in snapshot
            if e.resource_type == "Encounter"
            and json.loads(e.row["content"]).get("subject", {}).get("reference")
            == f"Patient/{patient}"
            and json.loads(e.row["content"])["status"] == "in-progress"
        ]
        for visit, encounter_event in enumerate(encounters):
            at, encounter = encounter_event.at, encounter_event.id
            ended = next(
                e.at
                for e in snapshot
                if e.resource_type == "Encounter"
                and e.id == encounter
                and json.loads(e.row["content"])["status"] == "finished"
            )
            consult_minutes = int((ended - at).total_seconds() / 60)
            slot = put(
                "Slot",
                f"slot:{visit}",
                {
                    "schedule": ref("Schedule", schedule["id"]),
                    "status": "busy",
                    "start": iso(at),
                    "end": iso(ended),
                },
                at - timedelta(hours=24),
            )
            appointment_fields = {
                "status": "booked",
                "start": iso(at),
                "end": iso(ended),
                "created": iso(max(base, at - timedelta(days=2))),
                "slot": [ref("Slot", slot["id"])],
                "participant": [
                    {"actor": ref("Patient", patient), "status": "accepted"},
                    {"actor": ref("Practitioner", practitioner), "status": "accepted"},
                ],
                "serviceType": [{"text": "Synthetic outpatient service"}],
            }
            for status, when in (
                ("booked", max(base, at - timedelta(days=2))),
                ("arrived", at - timedelta(minutes=10)),
                ("fulfilled", ended),
            ):
                put(
                    "Appointment",
                    f"appointment:{visit}",
                    {**appointment_fields, "status": status},
                    when,
                )
            for state, minute in (
                ("waiting", -10),
                ("called", -3),
                ("in-service", 0),
                ("completed", consult_minutes),
            ):
                put(
                    "Queue",
                    f"queue:{visit}",
                    {
                        "status": state,
                        "encounter": ref("Encounter", encounter),
                        "clinic": ref("Organization", organization),
                        "service": ref("HealthcareService", service["id"]),
                        "channel": "walk-in" if visit % 2 else "booked",
                    },
                    at + timedelta(minutes=minute),
                )
            paid = (index + visit) % 3 != 0
            amount = 50 + 25 * visit
            for status, minute in (
                ("draft", 1),
                ("issued", 41),
                ("balanced" if paid else "issued", 45),
            ):
                invoice = put(
                    "Invoice",
                    f"invoice:{visit}",
                    {
                        "status": status,
                        "date": iso(at),
                        "totalGross": {"value": amount, "currency": "USD"},
                        "recipient": ref("Patient", patient),
                        "extension": [
                            {
                                "url": "urn:synthetic:payment-status",
                                "valueCode": "succeeded" if paid else "failed",
                            }
                        ],
                    },
                    at + timedelta(minutes=minute),
                )
            put(
                "PaymentNotice",
                f"payment:{visit}",
                {
                    "status": "active",
                    "created": iso(at + timedelta(minutes=45)),
                    "request": ref("Invoice", invoice["id"]),
                    "payment": ref("Invoice", invoice["id"]),
                    "recipient": ref("Organization", organization),
                    "amount": {"value": amount if paid else 0, "currency": "USD"},
                    "paymentStatus": {"text": "paid" if paid else "unpaid"},
                },
                at + timedelta(minutes=45),
            )
            put(
                "PaymentReconciliation",
                f"reconciliation:{visit}",
                {
                    "status": "active",
                    "outcome": "complete",
                    "created": iso(at + timedelta(minutes=45)),
                    "paymentDate": at.date().isoformat(),
                    "paymentAmount": {
                        "value": amount if paid else 0,
                        "currency": "USD",
                    },
                    "detail": [
                        {
                            "type": {"text": "payment"},
                            "request": ref("Invoice", invoice["id"]),
                        }
                    ],
                },
                at + timedelta(minutes=45),
            )
            claim = put(
                "Claim",
                f"claim:{visit}",
                {
                    "status": "active",
                    "use": "claim",
                    "patient": ref("Patient", patient),
                    "type": {"text": "professional"},
                    "provider": ref("Practitioner", practitioner),
                    "created": iso(at),
                    "priority": {"text": "normal"},
                    "insurance": [
                        {
                            "sequence": 1,
                            "focal": True,
                            "coverage": ref("Coverage", coverage["id"]),
                        }
                    ],
                },
                at,
            )
            put(
                "ClaimResponse",
                f"claim-response:{visit}",
                {
                    "status": "active",
                    "use": "claim",
                    "patient": ref("Patient", patient),
                    "type": {"text": "professional"},
                    "created": iso(at + timedelta(hours=2)),
                    "insurer": ref("Organization", payer["id"]),
                    "request": ref("Claim", claim["id"]),
                    "outcome": "complete" if paid else "error",
                    "disposition": "Accepted"
                    if paid
                    else "Synthetic eligibility denial",
                },
                at + timedelta(hours=2),
            )
        for number, status in enumerate(("noshow", "cancelled", "cancelled", "booked")):
            at = base + timedelta(days=1, hours=number + 8)
            put(
                "Appointment",
                f"appointment-outcome:{number}",
                {
                    "status": "booked",
                    "start": iso(at),
                    "end": iso(at + timedelta(minutes=30)),
                    "created": iso(base),
                    "participant": [
                        {"actor": ref("Patient", patient), "status": "accepted"}
                    ],
                },
                base,
            )
            put(
                "Appointment",
                f"appointment-outcome:{number}",
                {
                    "status": status,
                    "start": iso(
                        at + (timedelta(days=1) if number == 3 else timedelta())
                    ),
                    "end": iso(
                        at + timedelta(minutes=30, days=1 if number == 3 else 0)
                    ),
                    "participant": [
                        {"actor": ref("Patient", patient), "status": "accepted"}
                    ],
                    "comment": (
                        "Synthetic late cancellation"
                        if number == 2
                        else "Synthetic reschedule"
                        if number == 3
                        else status
                    ),
                },
                at if status == "noshow" else at - timedelta(minutes=30),
            )
        for state, delta in (("earned", 100), ("redeemed", -25)):
            put(
                "PointEvent",
                f"points:{state}",
                {"status": state, "points": delta},
                base + timedelta(hours=2 if delta > 0 else 3),
            )
        put(
            "PatientPoint",
            "point-balance",
            {"points": 75, "tier": "silver"},
            base + timedelta(hours=3),
        )
        put(
            "Reward",
            "reward",
            {"status": "redeemed", "points": 25},
            base + timedelta(hours=3),
        )
        put(
            "BroadcastMessage",
            "campaign",
            {"status": "delivered", "campaign": "synthetic-retention"},
        )
        put(
            "DeviceToken",
            "device",
            {"platform": "synthetic", "token": "SYNTHETIC-NONFUNCTIONAL-TOKEN"},
        )
        for status, minute in (("sent", 1), ("delivered", 2), ("opened", 5)):
            put(
                "NotificationMessage",
                "notification",
                {"status": status, "channel": "push"},
                base + timedelta(minutes=minute),
            )
        put(
            "Communication",
            "reminder",
            {
                "status": "completed",
                "sent": iso(base),
                "received": iso(base + timedelta(minutes=5)),
            },
        )
        put(
            "SmartHealthLink",
            "health-link",
            {"status": "active", "url": "https://example.invalid/synthetic"},
        )
        put(
            "SmartHealthLinkAccess",
            "health-link-access",
            {
                "link": ref("SmartHealthLink", uid(f"workflow:{index}:health-link")),
                "status": "accessed",
            },
        )

        # Wave 2 fixture chain, separate from vital signs: a lab order actually has a specimen.
        lab_at = base + timedelta(days=2)
        put(
            "Condition",
            "quality-registry",
            {
                "code": {
                    "coding": [
                        {"system": "http://hl7.org/fhir/sid/icd-10-cm", "code": "E11.9"}
                    ]
                },
                "clinicalStatus": {
                    "coding": [
                        {
                            "system": "http://terminology.hl7.org/CodeSystem/condition-clinical",
                            "code": "active",
                        }
                    ]
                },
            },
            base,
        )
        lab_order = put(
            "ServiceRequest",
            "lab-order",
            {
                "status": "active",
                "intent": "order",
                "authoredOn": iso(lab_at),
                "code": {
                    "coding": [
                        {
                            "system": "http://loinc.org",
                            "code": "4548-4",
                            "display": "Hemoglobin A1c",
                        }
                    ]
                },
            },
            lab_at,
        )
        specimen = put(
            "Specimen",
            "lab-specimen",
            {
                "status": "available" if index % 2 == 0 else "unsatisfactory",
                "request": [ref("ServiceRequest", lab_order["id"])],
                "collection": {
                    "collectedDateTime": iso(lab_at + timedelta(minutes=15))
                },
            },
            lab_at + timedelta(minutes=15),
        )
        if index % 2:
            # Rejected specimen, followed by documented recollection before a result.
            put(
                "Specimen",
                "lab-specimen",
                {
                    "status": "available",
                    "request": [ref("ServiceRequest", lab_order["id"])],
                    "collection": {
                        "collectedDateTime": iso(lab_at + timedelta(minutes=30))
                    },
                    "note": [
                        {"text": "Synthetic recollection after rejected specimen"}
                    ],
                },
                lab_at + timedelta(minutes=30),
            )
        result = put(
            "Observation",
            "lab-result",
            {
                "status": "final",
                "basedOn": [ref("ServiceRequest", lab_order["id"])],
                "specimen": ref("Specimen", specimen["id"]),
                "effectiveDateTime": iso(lab_at + timedelta(hours=2)),
                "code": {"coding": [{"system": "http://loinc.org", "code": "4548-4"}]},
                "valueQuantity": {
                    "value": 6.5 if index % 2 == 0 else 8.0,
                    "unit": "%",
                    "system": "http://unitsofmeasure.org",
                    "code": "%",
                },
            },
            lab_at + timedelta(hours=2),
        )
        put(
            "DiagnosticReport",
            "lab-report",
            {
                "status": "final",
                "code": {"text": "Synthetic lab report"},
                "basedOn": [ref("ServiceRequest", lab_order["id"])],
                "specimen": [ref("Specimen", specimen["id"])],
                "result": [ref("Observation", result["id"])],
                "issued": iso(lab_at + timedelta(hours=2, minutes=5)),
            },
            lab_at + timedelta(hours=2, minutes=5),
        )
        put(
            "AlertEvent",
            "lab-alert",
            {"status": "acknowledged", "observation": ref("Observation", result["id"])},
            lab_at + timedelta(hours=2, minutes=10),
        )
        medications = [
            e
            for e in snapshot
            if e.resource_type == "MedicationRequest"
            and json.loads(e.row["content"])["subject"]["reference"]
            == f"Patient/{patient}"
        ]
        if medications and index % 2 == 0:
            medication = json.loads(medications[0].row["content"])
            for resource, relation in (
                ("MedicationDispense", "authorizingPrescription"),
                ("MedicationAdministration", "request"),
            ):
                put(
                    resource,
                    resource,
                    {
                        "status": "completed",
                        "medicationCodeableConcept": medication[
                            "medicationCodeableConcept"
                        ],
                        relation: [ref("MedicationRequest", medication["id"])]
                        if relation == "authorizingPrescription"
                        else ref("MedicationRequest", medication["id"]),
                        (
                            "whenHandedOver"
                            if resource == "MedicationDispense"
                            else "effectiveDateTime"
                        ): iso(lab_at),
                    },
                    lab_at,
                )
        procedure = {
            "status": "completed" if index % 2 == 0 else "not-done",
            "code": {"text": "Synthetic procedure"},
            "location": ref("Location", location["id"]),
            "extension": [
                {
                    "url": "urn:synthetic:planned-period",
                    "valuePeriod": {
                        "start": iso(lab_at),
                        "end": iso(lab_at + timedelta(minutes=45)),
                    },
                }
            ],
        }
        if index % 2 == 0:
            procedure["performedPeriod"] = {
                "start": iso(lab_at + timedelta(minutes=5)),
                "end": iso(lab_at + timedelta(minutes=50)),
            }
        else:
            procedure["statusReason"] = {"text": "Synthetic same-day cancellation"}
        put("Procedure", "procedure", procedure, lab_at)
        put(
            "Immunization",
            "immunization",
            {
                "status": "completed" if index % 2 == 0 else "not-done",
                "patient": ref("Patient", patient),
                "vaccineCode": {"text": "Synthetic vaccine"},
                "occurrenceDateTime": iso(lab_at),
                **(
                    {"statusReason": {"text": "Synthetic declined vaccination"}}
                    if index % 2
                    else {}
                ),
            },
            lab_at,
        )
        study = put(
            "ResearchStudy", "study", {"status": "active", "title": "Synthetic study"}
        )
        for state, day in (("candidate", 0), ("eligible", 1), ("on-study", 2)):
            put(
                "ResearchSubject",
                "trial-subject",
                {
                    "status": state,
                    "study": ref("ResearchStudy", study["id"]),
                    "individual": ref("Patient", patient),
                },
                base + timedelta(days=day),
            )
        put(
            "TrialEligibilityResult",
            "eligibility",
            {"eligible": True, "study": ref("ResearchStudy", study["id"])},
        )
        adverse = put(
            "AdverseEvent",
            "adverse",
            {
                "actuality": "actual",
                "date": iso(lab_at),
                "seriousness": {"text": "Synthetic SAE"},
            },
            lab_at,
        )
        batch = put(
            "AEBatch",
            "ae-batch",
            {"status": "reported", "reportedAt": iso(lab_at + timedelta(hours=6))},
            lab_at + timedelta(hours=6),
        )
        put(
            "AEBatchDetail",
            "ae-detail",
            {
                "batch": ref("AEBatch", batch["id"]),
                "event": ref("AdverseEvent", adverse["id"]),
            },
            lab_at + timedelta(hours=6),
        )
        ambulance = put("Ambulance", "ambulance", {"status": "available"})
        for state, minute in (("requested", 0), ("dispatched", 3), ("arrived", 15)):
            put(
                "CallRequest",
                "emergency",
                {"status": state, "ambulance": ref("Ambulance", ambulance["id"])},
                lab_at + timedelta(minutes=minute),
            )
        put(
            "AuditEvent",
            "activity-audit",
            {
                "type": {
                    "system": "http://terminology.hl7.org/CodeSystem/audit-event-type",
                    "code": "rest",
                },
                "action": "R",
                "recorded": iso(base),
                "outcome": "0",
                "agent": [
                    {"who": ref("Practitioner", practitioner), "requestor": False}
                ],
                "source": {"observer": ref("Organization", organization)},
                "entity": [
                    {
                        "detail": [
                            {"type": "run_id", "valueString": settings.run_id},
                            {"type": "outcome", "valueString": "synthetic fixture"},
                        ]
                    }
                ],
            },
        )
