package co.edu.unal.paralela;

import java.util.concurrent.Phaser;

/**
 * Clase que envuelve para implementar promedio iterativo usando
 * phasers de java.
 */
public final class OneDimAveragingPhaser {
    /**
     * Constructor por defecto.
     */
    private OneDimAveragingPhaser() {
    }

    /**
     * Implementación secuencial de un promedio iteractivo unidimensional.
     *
     * @param iterations El número de iteraciones que deben ser ejecutadas
     * @param myNew Un arreglo 'double' que inicia como el arreglo de salida
     * @param myVal Un arreglo 'double' que contiene la entrada inicial
     *        del problema del promedio iterativo 
     * @param n El tamaño de este problema
     */
    public static void runSequential(final int iterations, final double[] myNew,
            final double[] myVal, final int n) {
        double[] next = myNew;
        double[] curr = myVal;

        for (int iter = 0; iter < iterations; iter++) {
            for (int j = 1; j <= n; j++) {
                next[j] = (curr[j - 1] + curr[j + 1]) / 2.0;
            }
            double[] tmp = curr;
            curr = next;
            next = tmp;
        }
    }

    /**
     * Un ejemplo de implmentación paralela de promedio iterativo unidimiensional
     * que utiliza phasers como una barrera simple (arriveAndAwaitAdvance).
     *
     * @param iterations El número de iteraciones que deben ser ejecutadas
     * @param myNew Un arreglo 'double' que inicia como el arreglo de salida
     * @param myVal Un arreglo 'double' que contiene la entrada inicial
     *        del problema del promedio iterativo 
     * @param tasks El número de hilos/tareas para procesar 
     */
    public static void runParallelBarrier(final int iterations,
            final double[] myNew, final double[] myVal, final int n,
            final int tasks) {
        Phaser ph = new Phaser(0);
        ph.bulkRegister(tasks);

        Thread[] threads = new Thread[tasks];

        for (int ii = 0; ii < tasks; ii++) {
            final int i = ii;

            threads[ii] = new Thread(() -> {
                double[] threadPrivateMyVal = myVal;
                double[] threadPrivateMyNew = myNew;

                for (int iter = 0; iter < iterations; iter++) {
                    final int left = i * (n / tasks) + 1;
                    final int right = (i + 1) * (n / tasks);

                    for (int j = left; j <= right; j++) {
                        threadPrivateMyNew[j] = (threadPrivateMyVal[j - 1]
                            + threadPrivateMyVal[j + 1]) / 2.0;
                    }
                    ph.arriveAndAwaitAdvance();

                    double[] temp = threadPrivateMyNew;
                    threadPrivateMyNew = threadPrivateMyVal;
                    threadPrivateMyVal = temp;
                }
            });
            threads[ii].start();
        }

        for (int ii = 0; ii < tasks; ii++) {
            try {
                threads[ii].join();
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        }
    }

    /**
     * Un ejemplo de implmentación paralela de promedio iterativo unidimiensional
     * que utiliza los APIs phasers.arrive y Phaser.awaitAdvance para traslapar 
     * la computación con "barrier completion".
     *
     * PARA HACER: Completar este método basado en los métodos runSequential y
     * runParallelBarrier.
     *
     * @param iterations El número de iteraciones que deben ser ejecutadas
     * @param myNew Un arreglo 'double' que inicia como el arreglo de salida
     * @param myVal Un arreglo 'double' que contiene la entrada inicial
     *        del problema del promedio iterativo 
     * @param tasks El número de hilos/tareas para procesar 
     */
    public static void runParallelFuzzyBarrier(final int iterations,
        final double[] myNew, final double[] myVal, final int n,
        final int tasks) {
    final int workers = Math.min(tasks, n);
    Phaser[] phs = new Phaser[workers];
    for (int i = 0; i < workers; i++) {
        phs[i] = new Phaser(1);
    }

    Thread[] threads = new Thread[workers];

    for (int ii = 0; ii < workers; ii++) {
        final int i = ii;

        threads[ii] = new Thread(() -> {
            double[] threadPrivateMyVal = myVal;
            double[] threadPrivateMyNew = myNew;

            for (int iter = 0; iter < iterations; iter++) {
                final int left = (int) (((long) i * n) / workers) + 1;
                final int right = (int) (((long) (i + 1) * n) / workers);

                // 1) FRONTERAS: lo que los vecinos necesitan leer.
                //    Solo calculamos los extremos del bloque.
                if (left <= right) {
                    threadPrivateMyNew[left] = (threadPrivateMyVal[left - 1]
                            + threadPrivateMyVal[left + 1]) / 2.0;
                    if (right != left) {
                        threadPrivateMyNew[right] = (threadPrivateMyVal[right - 1]
                                + threadPrivateMyVal[right + 1]) / 2.0;
                    }
                }

                // 2) ANUNCIO: las fronteras ya están listas.
                final int phase = phs[i].arrive();

                // 3) TRABAJO LOCAL: calcular el interior MIENTRAS se espera
                //    a que los vecinos terminen sus fronteras.
                for (int j = left + 1; j < right; j++) {
                    threadPrivateMyNew[j] = (threadPrivateMyVal[j - 1]
                            + threadPrivateMyVal[j + 1]) / 2.0;
                }

                // 4) ESPERA: ahora sí, sincronizar con los vecinos.
                if (i > 0) {
                    phs[i - 1].awaitAdvance(phase);
                }
                if (i + 1 < workers) {
                    phs[i + 1].awaitAdvance(phase);
                }

                // 5) SWAP de buffers.
                double[] temp = threadPrivateMyNew;
                threadPrivateMyNew = threadPrivateMyVal;
                threadPrivateMyVal = temp;
            }
        });
        threads[ii].start();
    }

    for (int ii = 0; ii < workers; ii++) {
        try {
            threads[ii].join();
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
    }
}
}//mvn -f ejercicio_4/pom.xml -Dtest=OneDimAveragingPhaserTest test
//El menor entre task y n en caso de pocas tareas evita crear exceso como en el fork join
//phaser--> fasor, crea una barrera par auna cantidad de tareas
//phs[i] = new Phaser(1);
//phs[i].arrive(); 
// Aumenta en uno el número de tareas que han llegado a la barrera.
//como sólo tenemos un hilo por fasor, el fasor avanza de barrera inmediatamente.
//phs[i-1] y phs[i+1] son los fasores que controlan las barreras anteriores y posteriores.
//.awaitAdvance(phase); desbloquea cuando el número de fases es igual

