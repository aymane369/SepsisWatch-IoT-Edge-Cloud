// Réglages de Node-RED pour SepsisWatch.
// credentialSecret: false -> flows_cred.json est lisible et peut aller dans Git.
// Il ne contient aucun secret : le mot de passe MQTT est lu dans la variable MQTT_MDP_NODERED.
module.exports = {
    credentialSecret: false,
};