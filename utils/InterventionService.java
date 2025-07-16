// // package ocp.maintenance.prediction.service;

// // import java.time.LocalDateTime;
// // import java.util.HashMap;
// // import java.util.List;
// // import java.util.Map;
// // import java.util.Optional;

// // import org.springframework.stereotype.Service;

// // import ocp.maintenance.prediction.model.Intervention;
// // import ocp.maintenance.prediction.model.StatutIntervention;
// // import ocp.maintenance.prediction.repository.InterventionRepository;

// // @Service
// // public class InterventionService {

// //     private final InterventionRepository interventionRepository;

// //     public InterventionService(InterventionRepository interventionRepository) {
// //         this.interventionRepository = interventionRepository;
// //     }

// //     public List<Intervention> getAllInterventions() {
// //         return interventionRepository.findAll();
// //     }

// //     public Optional<Intervention> getInterventionById(Long id) {
// //         return interventionRepository.findById(id);
// //     }

// //     public Intervention saveIntervention(Intervention intervention) {
// //         return interventionRepository.save(intervention);
// //     }

// //     // public Intervention updateIntervention(Long id, Intervention newData) {
// //     //     Intervention existing = interventionRepository.findById(id)
// //     //             .orElseThrow(() -> new RuntimeException("Intervention non trouvée"));
        
// //     //     existing.setStatut(newData.getStatut());
// //     //     existing.setDateFin(newData.getDateFin());
// //     //     existing.setCommentaire(newData.getCommentaire());
// //     //     existing.setEmploye(newData.getEmploye());
// //     //     existing.setAlerte(newData.getAlerte());
// //     //     return interventionRepository.save(existing);
// //     // }
// //             public Intervention updateIntervention(Long id, Intervention newData) {
// //             Intervention existing = interventionRepository.findById(id)
// //                     .orElseThrow(() -> new RuntimeException("Intervention non trouvée avec l'ID : " + id));

// //             if (newData.getStatut() != null) {
// //                 existing.setStatut(newData.getStatut());
// //             }

// //             if (newData.getDateFin() != null) {
// //                 existing.setDateFin(newData.getDateFin());
// //             }

// //             if (newData.getDetails() != null) {
// //                 existing.setDetails(newData.getDetails());
// //             }

// //             if (newData.getEmploye() != null) {
// //                 existing.setEmploye(newData.getEmploye());
// //             }

// //             if (newData.getEquipement() != null) {
// //                 existing.setEquipement(newData.getEquipement());
// //             }

// //             return interventionRepository.save(existing);
// //         }


// //     public void deleteIntervention(Long id) {
// //         interventionRepository.deleteById(id);
// //     }

// //     public List<Intervention> getByEmployeId(Long employeId) {
// //         return interventionRepository.findByEmployeId(employeId);
// //     }

// //     public List<Intervention> getByEquipementId(Long equipementId) {
// //         return interventionRepository.findByEquipementId(equipementId);
// //     }

// //     public List<Intervention> getByDateDebutBetween(LocalDateTime start, LocalDateTime end) {
// //         return interventionRepository.findByDateDebutBetween(start, end);
// //     }

// //     public List<Intervention> getInterventionsEnCours() {
// //         return interventionRepository.findByDateFinIsNull();
// //     }

// //     public List<Intervention> getByStatut(StatutIntervention statut) {
// //         return interventionRepository.findByStatut(statut);
// //     }

// //     public List<Intervention> getByEmployeIdAndStatut(Long employeId, StatutIntervention statut) {
// //         return interventionRepository.findByEmployeIdAndStatut(employeId, statut);
// //     }

// //     public Map<String, Long> getStatistiquesGlobales() {
// //         Map<String, Long> stats = new HashMap<>();
// //         stats.put("total", interventionRepository.count());
// //         stats.put("enCours", interventionRepository.countByStatut(StatutIntervention.EN_COURS));
// //         stats.put("terminee", interventionRepository.countByStatut(StatutIntervention.TERMINEE));
// //         return stats;
// //     }
// // }


// package ocp.maintenance.prediction.service;

// import java.time.LocalDateTime;
// import java.util.HashMap;
// import java.util.List;
// import java.util.Map;
// import java.util.Optional;
// import java.util.stream.Collectors;

// import org.springframework.stereotype.Service;

// import jakarta.transaction.Transactional;
// import ocp.maintenance.prediction.dto.InterventionDTO;
// import ocp.maintenance.prediction.model.Equipement;
// import ocp.maintenance.prediction.model.Intervention;
// import ocp.maintenance.prediction.model.StatutIntervention;
// import ocp.maintenance.prediction.repository.EquipementRepository;
// import ocp.maintenance.prediction.repository.InterventionRepository;
// import lombok.RequiredArgsConstructor;


// @Service
// @RequiredArgsConstructor
// public class InterventionService {

//     private final InterventionRepository interventionRepository = null;
//     private final EquipementRepository equipementRepository = null;
// public List<Intervention> getAllInterventions() {
//     return interventionRepository.findAll();
// }

// public Optional<Intervention> getInterventionById(Long id) {
//     return interventionRepository.findById(id);
// }

// @Transactional
// public Intervention saveIntervention(Intervention intervention) {
//     return interventionRepository.save(intervention);
// }

// @Transactional
// public Intervention updateIntervention(Long id, Intervention updated) {
//     return interventionRepository.findById(id).map(existing -> {
//         existing.setDetails(updated.getDetails());
//         existing.setDateDebut(updated.getDateDebut());
//         existing.setDateFin(updated.getDateFin());
//         existing.setStatut(updated.getStatut());
//         existing.setEmploye(updated.getEmploye());
//         existing.setEquipement(updated.getEquipement());
//         return interventionRepository.save(existing);
//     }).orElseThrow(() -> new RuntimeException("Intervention non trouvée"));
// }

// @Transactional
// public void deleteIntervention(Long id) {
//     interventionRepository.deleteById(id);
// }

// public List<Intervention> getByEmployeId(Long employeId) {
//     return interventionRepository.findByEmployeId(employeId);
// }

// public List<Intervention> getByEquipementId(Long equipementId) {
//     return interventionRepository.findByEquipementId(equipementId);
// }

// public List<Intervention> getByDateDebutBetween(LocalDateTime start, LocalDateTime end) {
//     return interventionRepository.findByDateDebutBetween(start, end);
// }

// public List<Intervention> getInterventionsEnCours() {
//     return interventionRepository.findByDateFinIsNull();
// }

// public List<Intervention> getByStatut(StatutIntervention statut) {
//     return interventionRepository.findByStatut(statut);
// }

// public List<Intervention> getByEmployeIdAndStatut(Long employeId, StatutIntervention statut) {
//     return interventionRepository.findByEmployeIdAndStatut(employeId, statut);
// }

// public Map<String, Long> getStatistiquesGlobales() {
//     Map<String, Long> stats = new HashMap<>();
//     for (StatutIntervention statut : StatutIntervention.values()) {
//         stats.put(statut.name(), interventionRepository.countByStatut(statut));
//     }
//     return stats;
// }
 {
        "id": 289500,
        "message": "2025-07-08 09:50:31 - 🚨 Anomalie #10 détectée ! Prévue pour : 2025-07-08 10:01:31",
        "typeAnomalie": "Anomalie",
        "equipement": null,
        "employe": {
            "id": 2,
            "username": "IKRAM",
            "password": "$2a$10$kefNvPslpjoQsZ6vUCC37e08Xb5Ab4a71/T/q1rp2wciMjpbNIUL6",
            "nom": "KOURTASS",
            "phone": "+212693746717",
            "email": "ikramkourtasse1234@gmail.com",
            "role": "ADMINISTRATEUR",
            "createdAt": "2025-05-30T09:27:21.952+00:00"
        },
        "capteur": null,
        "dateCreation": "2025-07-08T09:50:31.955131",
        "luPar": {
            "id": 1,
            "username": "SAAD",
            "password": "$2a$10$8Gj25mr8H3DUzpFriILVzebz3/o8bpXABVdmEFJqBW7xSYhjvgiJK",
            "nom": "Aouzal",
            "phone": "+212623443647",
            "email": "Saad34@gmail.com",
            "role": "OPERATEUR",
            "createdAt": "2025-05-30T07:05:01.661+00:00"
        },
        "lue": true,
        "statut": "OUVERTE"
    },