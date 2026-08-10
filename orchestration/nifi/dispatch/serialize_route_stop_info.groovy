// =============================================================================
// OPTIMISTICA / ColDispatchs - SerializarRouteStopInfo_a_JSON
// Procesador: ExecuteGroovyScript
// Ubicacion : entre GetMongo y ConvertRecord
// =============================================================================
//
// POR QUE EXISTE
// --------------
// RouteStopInfo es un array de objetos anidados de 4 niveles. Se decidio
// guardarlo como texto JSON en las tres capas (Landing, Bronze, Silver) para
// no modelar el anidamiento todavia.
//
// JsonTreeReader NO puede hacer esa conversion. Con el esquema Avro declarando
// el campo como "string" y el JSON trayendo un array, falla con:
//
//   MalformedRecordException: Successfully parsed a JSON object from input
//   but failed to convert it into a Record object with the given schema
//   Caused by: java.lang.ClassCastException
//
// Verificado en la tarea 1 del documento de ColDispatchs.
//
// POR QUE UN SCRIPT
// -----------------
// Alternativas evaluadas con procesadores de fabrica:
//
//   JoltTransformJSON   no ofrece en este flujo una serializacion confiable
//                       del array completo como texto JSON
//   ReplaceText/regex   fragil: 4 niveles de llaves y comillas anidadas
//   UpdateRecord        corre DESPUES del Record Reader, llega tarde
//   $function en Mongo  requiere JS del lado del servidor, suele estar
//                       deshabilitado en entornos corporativos
//
// El punto mas simple y seguro para hacerlo es sobre el JSON crudo, antes de
// que ConvertRecord aplique el contrato Avro. Un procesador custom en Java
// seria otra opcion, con mucho mas costo de mantenimiento.
//
// IDEMPOTENTE
// -----------
// Si el campo ya es un String no lo vuelve a serializar. Sin esa guarda, un
// camino de reintento que pase dos veces por aca produciria un string
// doblemente escapado: seguiria siendo JSON valido, pero al parsearlo
// devolveria otro string en lugar del array.
//
// CONSIDERACION DE VOLUMEN
// ------------------------
// JsonSlurper NO lee en streaming: construye el grafo de objetos completo en
// memoria, y el JSON parseado ocupa varias veces lo que ocupa el texto crudo.
//
// Con los 35 documentos de DEV es irrelevante. En PROD, este script le pone un
// techo a Results Per FlowFile que no depende del throughput sino del heap de
// NiFi. Estimacion gruesa con RouteStopInfo de ~5 KB por documento:
//
//   Results Per FlowFile     texto crudo     heap estimado
//              1                  8 KB          ~50 KB
//          1.000                  8 MB         ~50 MB
//          5.000                 40 MB        ~250 MB
//
// Medir con volumetria real antes de subir ese parametro en PROD.
// =============================================================================
 
import groovy.json.JsonSlurper
import groovy.json.JsonOutput
 
def ff = session.get()
if (!ff) return
 
try {
    ff.write { streamIn, streamOut ->
        def datos = new JsonSlurper().parse(streamIn, 'UTF-8')
 
        // El FlowFile trae un documento o un array de documentos segun el
        // valor de Results Per FlowFile en GetMongo. Se normaliza a lista
        // para que el script funcione con cualquiera de los dos.
        def lista = (datos instanceof List) ? datos : [datos]
 
        lista.eachWithIndex { doc, indice ->
 
            // Si llegara algo que no es un documento, conviene un mensaje
            // claro en lugar de un MissingPropertyException.
            if (!(doc instanceof Map)) {
                throw new IllegalArgumentException(
                    "El elemento ${indice} del FlowFile no es un documento JSON"
                )
            }
 
            // Notacion de corchetes y no doc.RouteStopInfo: deja explicito
            // que se accede a una clave del JSON y evita la resolucion de
            // propiedades de Groovy.
            def routeStopInfo = doc['RouteStopInfo']
 
            if (routeStopInfo != null && !(routeStopInfo instanceof String)) {
                doc['RouteStopInfo'] = JsonOutput.toJson(routeStopInfo)
            }
 
            // Si no existe o viene null se conserva asi: no se sustituye
            // por "[]" ni por ningun valor de relleno.
        }
 
        def salida = (datos instanceof List) ? lista : lista[0]
        streamOut.write(JsonOutput.toJson(salida).getBytes('UTF-8'))
    }
 
    REL_SUCCESS << ff
 
} catch (Exception e) {
    log.error('Error serializando RouteStopInfo', e)
    REL_FAILURE << ff
}